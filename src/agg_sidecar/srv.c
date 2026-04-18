/*
 * agg_sidecar: local-fast-path prototype.
 * Reads /tmp/agg_oid_map.bin (produced by tools/gather_daemon/dump_oids) and
 * issues vos_obj_fetch on a target xstream to bypass the Mercury RPC envelope.
 */

#define D_LOGFAC DD_FAC(server)

#include <daos_srv/daos_engine.h>
#include <daos_srv/vos.h>
#include <daos_srv/container.h>
#include <daos_srv/pool.h>
#include <daos_srv/dtx_srv.h>
#include <daos/rpc.h>
#include <daos/object.h>
#include <daos/placement.h>
#include <daos/dtx.h>
#include <gurt/common.h>
#include <pthread.h>
#include <unistd.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <stdatomic.h>

#define AGG_POOL_UUID "e34a96de-51e3-4eab-8b9f-80c5c4ecd90f"
#define AGG_CONT_UUID "b631fd89-f531-410a-b430-29dea5253e1d"
#define AGG_OID_FILE  "/tmp/agg_oid_map.bin"
#define AGG_TEST_OID_FILE "/tmp/agg_test_oid.bin"
#define AGG_TEST_OID_FILE_BRAVO "/tmp/agg_test_oid_bravo.bin"
#define AGG_BENCH_OID_FILE "/tmp/agg_bench_oids.bin"
#define AGG_READ_SZ   65536          /* 64 KiB per key */

static pthread_t g_bench_thread;
static volatile int g_stop;

struct oid_map {
	daos_obj_id_t	*oids;
	uint64_t	 count;
};

static struct oid_map g_map;

static int __attribute__((unused))
load_oid_map(const char *path, struct oid_map *out)
{
	FILE *f = fopen(path, "rb");
	if (!f) { D_ERROR("agg: fopen %s failed\n", path); return -1; }
	uint64_t cnt;
	if (fread(&cnt, sizeof(cnt), 1, f) != 1) { fclose(f); return -1; }
	daos_obj_id_t *arr = calloc(cnt, sizeof(daos_obj_id_t));
	for (uint64_t i = 0; i < cnt; ++i) {
		if (fread(&arr[i], sizeof(daos_obj_id_t), 1, f) != 1) { fclose(f); free(arr); return -1; }
		uint32_t nl;
		if (fread(&nl, sizeof(nl), 1, f) != 1) { fclose(f); free(arr); return -1; }
		char skip[64];
		if (nl > sizeof(skip)) nl = sizeof(skip);
		if (fread(skip, 1, nl, f) != nl) { fclose(f); free(arr); return -1; }
	}
	fclose(f);
	out->oids = arr;
	out->count = cnt;
	D_INFO("agg: loaded %lu oids\n", cnt);
	return 0;
}

/* Runs on target xstream. Reads one key via vos_obj_fetch. */
struct fetch_arg {
	struct ds_cont_child	*cont;
	daos_obj_id_t		 oid;
	uint32_t		 id_shard;
	uint32_t		 id_layout_ver;
	uint64_t		 elapsed_us;
	uint64_t		 got_size;
	unsigned char		 first_byte;
	int			 rc;
};

/* Write 64 KiB of a byte pattern into the array object at offset 0.
 * Mirrors fetch_one_ult's IOD shape — just calls vos_obj_update instead. */
static int
write_one_ult(void *arg)
{
	struct fetch_arg	*a = arg;
	daos_unit_oid_t		 uoid = {.id_pub = a->oid,
					 .id_shard = a->id_shard,
					 .id_layout_ver = a->id_layout_ver};
	uint64_t		 dkey_val = 1;
	char			 akey_val = '0';
	daos_key_t		 dkey;
	daos_iod_t		 iod = {0};
	daos_recx_t		 recx = {.rx_idx = 0, .rx_nr = AGG_READ_SZ};
	d_sg_list_t		 sgl = {0};
	d_iov_t			 iov;
	char			*buf;
	struct timespec		 t0, t1;
	int			 rc;

	buf = malloc(AGG_READ_SZ);
	if (!buf) { a->rc = -ENOMEM; return -1; }
	/* Use first_byte as the write pattern so caller controls what's written */
	memset(buf, (int)a->first_byte, AGG_READ_SZ);

	d_iov_set(&dkey, &dkey_val, sizeof(dkey_val));
	d_iov_set(&iod.iod_name, &akey_val, 1);
	iod.iod_type  = DAOS_IOD_ARRAY;
	iod.iod_size  = 1;
	iod.iod_nr    = 1;
	iod.iod_recxs = &recx;
	d_iov_set(&iov, buf, AGG_READ_SZ);
	sgl.sg_nr = 1;
	sgl.sg_iovs = &iov;

	uint32_t pm_ver = a->cont->sc_pool->spc_map_version;
	daos_epoch_t epoch = d_hlc_get();

	struct dtx_id       dti;
	daos_dti_gen(&dti, false);
	struct dtx_epoch    dtx_ep = {.oe_value = epoch, .oe_first = epoch, .oe_flags = 0};
	struct dtx_handle  *dth = NULL;
	uint64_t            dkey_hash = dkey_val;   /* uint64-dkey hash = the value itself */

	/* Only log for the first few ops — otherwise 2048 × 5 lines overwhelms the log */
	static _Atomic int w_trace_count = 0;
	int trace = (atomic_fetch_add(&w_trace_count, 1) < 3);

	clock_gettime(CLOCK_MONOTONIC, &t0);

	if (trace) D_INFO("agg: W_TRACE step=pre dtx_begin oid.hi=%lx lo=%lx epoch=%lx pm_ver=%u\n",
			  a->oid.hi, a->oid.lo, (unsigned long)epoch, pm_ver);

	rc = dtx_begin(a->cont->sc_hdl, &dti, &dtx_ep,
		       1 /*sub_modification_cnt — was 0; triggers vos_dtx_attach*/,
		       pm_ver,
		       &uoid,
		       NULL /*dti_cos*/, 0,
		       0 /*flags*/,
		       NULL /*mbs*/,
		       &dth);
	if (trace) D_INFO("agg: W_TRACE step=dtx_begin rc=%d dth=%p\n", rc, dth);

	if (rc == 0) {
		rc = dtx_sub_init(dth, &uoid, dkey_hash);
		if (trace) D_INFO("agg: W_TRACE step=dtx_sub_init rc=%d\n", rc);

		if (rc == 0) {
			rc = vos_obj_update_ex(a->cont->sc_hdl, uoid, epoch, pm_ver, 0,
					       &dkey, 1, &iod, NULL /*csums*/, &sgl, dth);
			if (trace) D_INFO("agg: W_TRACE step=vos_obj_update_ex rc=%d iod_size=%lu\n",
					  rc, iod.iod_size);
		}
		int end_rc = dtx_end(dth, a->cont, rc);
		if (trace) D_INFO("agg: W_TRACE step=dtx_end rc=%d (prev rc=%d)\n", end_rc, rc);
		if (rc == 0) rc = end_rc;
	}
	clock_gettime(CLOCK_MONOTONIC, &t1);
	a->elapsed_us = (t1.tv_sec - t0.tv_sec) * 1000000ULL + (t1.tv_nsec - t0.tv_nsec) / 1000;
	a->rc = rc;
	a->got_size = iod.iod_size;

	free(buf);
	return rc;
}

static int
fetch_one_ult(void *arg)
{
	struct fetch_arg	*a = arg;
	daos_unit_oid_t		 uoid = {.id_pub = a->oid,
					 .id_shard = a->id_shard,
					 .id_layout_ver = a->id_layout_ver};
	uint64_t		 dkey_val = 1;     /* chunk 0 = dkey 1 (dc_array compute_dkey) */
	char			 akey_val = '0';
	daos_key_t		 dkey;
	daos_iod_t		 iod = {0};
	daos_recx_t		 recx = {.rx_idx = 0, .rx_nr = AGG_READ_SZ};
	d_sg_list_t		 sgl = {0};
	d_iov_t			 iov;
	char			*buf;
	struct timespec		 t0, t1;
	int			 rc;

	buf = calloc(1, AGG_READ_SZ);
	if (!buf) { a->rc = -ENOMEM; return -1; }

	d_iov_set(&dkey, &dkey_val, sizeof(dkey_val));
	d_iov_set(&iod.iod_name, &akey_val, 1);
	iod.iod_type  = DAOS_IOD_ARRAY;
	iod.iod_size  = 1;
	iod.iod_nr    = 1;
	iod.iod_recxs = &recx;
	d_iov_set(&iov, buf, AGG_READ_SZ);
	sgl.sg_nr = 1;
	sgl.sg_iovs = &iov;

	clock_gettime(CLOCK_MONOTONIC, &t0);
	rc = vos_obj_fetch(a->cont->sc_hdl, uoid, DAOS_EPOCH_MAX, 0,
			   &dkey, 1, &iod, &sgl);
	clock_gettime(CLOCK_MONOTONIC, &t1);
	a->elapsed_us = (t1.tv_sec - t0.tv_sec) * 1000000ULL + (t1.tv_nsec - t0.tv_nsec) / 1000;
	a->rc = rc;
	a->got_size = iod.iod_size;
	a->first_byte = (unsigned char)buf[0];
	free(buf);
	return rc;
}

/* Search for a target OID across all objects on this target.  If found,
 * record id_shard and id_layout_ver back into fetch_arg so the caller can
 * do vos_obj_fetch with the right placement. */
static int
iter_dkeys_ult(void *arg)
{
	struct fetch_arg	*a = arg;
	vos_iter_param_t	 param = {0};
	daos_handle_t		 ih = DAOS_HDL_INVAL;
	int			 count = 0;
	int			 rc;

	param.ip_hdl = a->cont->sc_hdl;
	param.ip_epr.epr_lo = 0;
	param.ip_epr.epr_hi = DAOS_EPOCH_MAX;

	rc = vos_iter_prepare(VOS_ITER_OBJ, &param, &ih, NULL);
	if (rc) {
		D_ERROR("agg: vos_iter_prepare OBJ rc=%d\n", rc);
		a->rc = rc;
		return rc;
	}

	a->got_size = 0;
	a->first_byte = 0;

	rc = vos_iter_probe(ih, NULL);
	while (rc == 0) {
		vos_iter_entry_t entry = {0};
		rc = vos_iter_fetch(ih, &entry, NULL);
		if (rc != 0)
			break;
		if (entry.ie_oid.id_pub.hi == a->oid.hi &&
		    entry.ie_oid.id_pub.lo == a->oid.lo) {
			D_INFO("agg: MATCH count=%d oid.hi=%lx oid.lo=%lx shard=%u layout_ver=%u\n",
			       count, entry.ie_oid.id_pub.hi, entry.ie_oid.id_pub.lo,
			       entry.ie_oid.id_shard, entry.ie_oid.id_layout_ver);
			a->got_size = 1; /* flag: found */
			a->first_byte = (unsigned char)entry.ie_oid.id_shard;
			/* pack layout_ver into elapsed_us field (repurposed) */
			a->elapsed_us = entry.ie_oid.id_layout_ver;
			break;
		}
		count++;
		rc = vos_iter_next(ih, NULL);
	}

	vos_iter_finish(ih);
	a->rc = (rc == -DER_NONEXIST) ? 0 : rc;
	/* Record total scanned for diagnostic */
	if (a->got_size == 0)
		a->got_size = (uint64_t)count | 0x8000000000000000ULL; /* high bit = "not found, scanned N" */
	return 0;
}

/* Forward: slice_work struct defined inside bench_thread_fn. Must match exactly. */
struct slice_work_extern {
	daos_obj_id_t		*oids;
	uint32_t		*idx_list;
	uint32_t		 n;
	int			 target;
	int			 do_write;
	struct ds_cont_child	*cont;
	uint64_t		*lat_out;
	uint32_t		 success_count;
	atomic_int		*pending;
};

/* Runs on target xstream; processes one slice serially. */
void
agg_worker_ult(void *arg)
{
	struct slice_work_extern *s = (struct slice_work_extern *)arg;
	char *buf = malloc(AGG_READ_SZ);
	if (!buf) {
		atomic_fetch_sub(s->pending, 1);
		return;
	}

	for (uint32_t i = 0; i < s->n; ++i) {
		uint32_t oid_idx = s->idx_list[i];
		daos_obj_id_t oid = s->oids[oid_idx];
		daos_unit_oid_t uoid = {.id_pub = oid, .id_shard = 6, .id_layout_ver = 2};
		uint64_t dkey_val = 1;
		char akey_val = '0';
		daos_key_t dkey;
		daos_iod_t iod = {0};
		daos_recx_t recx = {.rx_idx = 0, .rx_nr = AGG_READ_SZ};
		d_iov_t iov;
		d_sg_list_t sgl = {0};
		struct timespec t0, t1;
		int rc;

		d_iov_set(&dkey, &dkey_val, sizeof(dkey_val));
		d_iov_set(&iod.iod_name, &akey_val, 1);
		iod.iod_type  = DAOS_IOD_ARRAY;
		iod.iod_size  = 1;
		iod.iod_nr    = 1;
		iod.iod_recxs = &recx;
		d_iov_set(&iov, buf, AGG_READ_SZ);
		sgl.sg_nr = 1;
		sgl.sg_iovs = &iov;

		clock_gettime(CLOCK_MONOTONIC, &t0);
		if (s->do_write) {
			memset(buf, 0xBC, AGG_READ_SZ);
			uint32_t pm_ver = s->cont->sc_pool->spc_map_version;
			daos_epoch_t epoch = d_hlc_get();
			rc = vos_obj_update(s->cont->sc_hdl, uoid, epoch, pm_ver, 0,
					    &dkey, 1, &iod, NULL, &sgl);
		} else {
			rc = vos_obj_fetch(s->cont->sc_hdl, uoid, DAOS_EPOCH_MAX, 0,
					   &dkey, 1, &iod, &sgl);
		}
		clock_gettime(CLOCK_MONOTONIC, &t1);
		uint64_t elapsed = (t1.tv_sec - t0.tv_sec) * 1000000ULL +
				   (t1.tv_nsec - t0.tv_nsec) / 1000;

		if (rc == 0) {
			s->lat_out[s->success_count++] = elapsed;
		}
	}

	free(buf);
	atomic_fetch_sub(s->pending, 1);
}

static int
cont_lookup_ult(void *arg)
{
	uuid_t			 pool_uuid, cont_uuid;
	struct ds_cont_child	**cont_out = arg;

	uuid_parse(AGG_POOL_UUID, pool_uuid);
	uuid_parse(AGG_CONT_UUID, cont_uuid);
	return ds_cont_child_lookup(pool_uuid, cont_uuid, cont_out);
}

static void *
bench_thread_fn(void *arg)
{
	(void)arg;
	D_INFO("agg: bench thread started\n");
	sleep(15);

	/* For debug: load single test OID */
	daos_obj_id_t test_oid = {0};
	FILE *tf = fopen(AGG_TEST_OID_FILE, "rb");
	if (tf) {
		if (fread(&test_oid, sizeof(test_oid), 1, tf) != 1) {
			D_ERROR("agg: failed to read %s\n", AGG_TEST_OID_FILE);
		}
		fclose(tf);
		D_INFO("agg: test oid from file: hi=%lx lo=%lx\n", test_oid.hi, test_oid.lo);
	}

	struct ds_cont_child *cont = NULL;
	int rc = dss_ult_execute(cont_lookup_ult, &cont, NULL, NULL, DSS_XS_VOS, 0, 0);
	if (rc || !cont) {
		D_ERROR("agg: cont lookup rc=%d cont=%p\n", rc, cont);
		return NULL;
	}
	D_INFO("agg: cont ready sc_hdl=%p\n", (void *)cont->sc_hdl.cookie);

	/* Search for the test OID on each of the 8 targets */
	int found_tgt = -1;
	uint32_t found_shard = 0, found_lv = 0;
	for (int tgt = 0; tgt < 8 && !g_stop && found_tgt < 0; ++tgt) {
		struct fetch_arg fa = {.cont = cont, .oid = test_oid};
		rc = dss_ult_execute(iter_dkeys_ult, &fa, NULL, NULL, DSS_XS_VOS, tgt, 0);
		if ((fa.got_size & 0x8000000000000000ULL) == 0 && fa.got_size != 0) {
			found_tgt = tgt;
			found_shard = fa.first_byte;
			found_lv = (uint32_t)fa.elapsed_us;
			D_INFO("agg: SEARCH tgt=%d FOUND shard=%u layout_ver=%u\n",
			       tgt, found_shard, found_lv);
		} else {
			D_INFO("agg: SEARCH tgt=%d NOT_FOUND scanned=%llu\n",
			       tgt, (unsigned long long)(fa.got_size & 0x7FFFFFFFFFFFFFFFULL));
		}
	}

	if (found_tgt >= 0) {
		struct fetch_arg fa = {.cont = cont, .oid = test_oid,
				       .id_shard = found_shard,
				       .id_layout_ver = found_lv};
		rc = dss_ult_execute(fetch_one_ult, &fa, NULL, NULL, DSS_XS_VOS, found_tgt, 0);
		D_INFO("agg: ACTUAL_FETCH tgt=%d shard=%u lv=%u dispatch_rc=%d worker_rc=%d got_size=%lu first=0x%02x elapsed=%luus\n",
		       found_tgt, found_shard, found_lv, rc, fa.rc,
		       fa.got_size, fa.first_byte, fa.elapsed_us);
	}

	/* ===================================================================
	 * OPTION C: resolve placement via pl_obj_place (no iteration needed).
	 * For dfs chunk 0 (dkey=uint64(1)), d_hash_jump(1, 8) == 6 is constant,
	 * so id_shard=6 always. id_layout_ver=2 is container-wide.
	 * Only the target index varies per OID — we get it from pl_obj_place.
	 * =================================================================== */
	struct placement_cache {
		daos_obj_id_t	oid;
		int		tgt;
		uint32_t	id_shard;
		uint32_t	id_layout_ver;
	};

	daos_obj_id_t bravo_oid = {0};
	FILE *bf = fopen(AGG_TEST_OID_FILE_BRAVO, "rb");
	if (bf) { if (fread(&bravo_oid, sizeof(bravo_oid), 1, bf) != 1) {} fclose(bf); }

	daos_obj_id_t test_oids[2] = {test_oid, bravo_oid};
	for (int k = 0; k < 2; ++k) {
		daos_obj_id_t oid = test_oids[k];
		if (oid.hi == 0 && oid.lo == 0) continue;

		uuid_t pool_uuid;
		uuid_parse(AGG_POOL_UUID, pool_uuid);
		struct pl_map *pl_map = pl_map_find(pool_uuid, oid);
		if (!pl_map) { D_ERROR("agg: pl_map_find NULL for oid[%d]\n", k); continue; }

		struct daos_obj_md md = {0};
		md.omd_id = oid;
		md.omd_ver = 1;

		struct pl_obj_layout *layout = NULL;
		int prc = pl_obj_place(pl_map, 2, &md, 0, NULL, &layout);
		if (prc || !layout) {
			D_ERROR("agg: pl_obj_place oid[%d] rc=%d\n", k, prc);
			pl_map_decref(pl_map);
			continue;
		}

		/* Shard 6 for chunk-0 (d_hash_jump(dkey=1, grp_nr=8) = 6) */
		uint32_t target_for_shard6 = layout->ol_shards[6].po_index;
		uint32_t shard_val = layout->ol_shards[6].po_shard;
		D_INFO("agg: OPT_C oid[%d]=%lx/%lx shard6_target=%u shard_val=%u\n",
		       k, oid.hi, oid.lo, target_for_shard6, shard_val);

		pl_obj_layout_free(layout);
		pl_map_decref(pl_map);

		/* Now actually fetch via this placement */
		struct fetch_arg fa = {.cont = cont, .oid = oid,
				       .id_shard = 6, .id_layout_ver = 2};
		rc = dss_ult_execute(fetch_one_ult, &fa, NULL, NULL,
				     DSS_XS_VOS, (int)target_for_shard6, 0);
		D_INFO("agg: OPT_C_FETCH oid[%d] tgt=%u dispatch_rc=%d worker_rc=%d got_size=%lu first=0x%02x elapsed=%luus\n",
		       k, target_for_shard6, rc, fa.rc, fa.got_size, fa.first_byte, fa.elapsed_us);

		/* ============ WRITE TEST ============ */
		/* Overwrite with pattern 0xBC via vos_obj_update */
		struct fetch_arg wa = {.cont = cont, .oid = oid,
				       .id_shard = 6, .id_layout_ver = 2,
				       .first_byte = 0xBC};
		rc = dss_ult_execute(write_one_ult, &wa, NULL, NULL,
				     DSS_XS_VOS, (int)target_for_shard6, 0);
		D_INFO("agg: WRITE oid[%d] tgt=%u dispatch_rc=%d worker_rc=%d elapsed=%luus\n",
		       k, target_for_shard6, rc, wa.rc, wa.elapsed_us);

		/* Read back via our VOS path — should see 0xBC */
		struct fetch_arg rba = {.cont = cont, .oid = oid,
					.id_shard = 6, .id_layout_ver = 2};
		rc = dss_ult_execute(fetch_one_ult, &rba, NULL, NULL,
				     DSS_XS_VOS, (int)target_for_shard6, 0);
		D_INFO("agg: READBACK oid[%d] tgt=%u worker_rc=%d first=0x%02x elapsed=%luus (expect 0xbc)\n",
		       k, target_for_shard6, rba.rc, rba.first_byte, rba.elapsed_us);
	}

	/* ===================================================================
	 * PHASE 2d-bis: SELF-WRITE — 16 fresh OC_S1 OIDs, no dfs prepop.
	 * Triggered by /tmp/agg_phase == "selfwrite".
	 * Generates OIDs in-module, computes placement, writes 64 KiB each
	 * via the same write_one_ult+dss_ult_execute(DSS_XS_VOS, tgt) path.
	 * =================================================================== */
	{
		char phase_check[32] = {0};
		FILE *pcf = fopen("/tmp/agg_phase", "r");
		if (pcf) {
			if (fgets(phase_check, sizeof(phase_check), pcf)) {
				for (int i = 0; phase_check[i]; ++i)
					if (phase_check[i]=='\n' || phase_check[i]=='\r') phase_check[i]=0;
			}
			fclose(pcf);
		}
		if (strcmp(phase_check, "selfwrite") == 0) {
			D_INFO("agg: SELFWRITE starting 16 OC_S1 fresh-OID writes\n");
			uuid_t pool_uuid;
			uuid_parse(AGG_POOL_UUID, pool_uuid);
			int ok = 0;
			for (int i = 0; i < 16 && !g_stop; ++i) {
				daos_obj_id_t oid = { .lo = 0x1000ULL + i, .hi = 0 };
				int src = daos_obj_set_oid_by_class(&oid, DAOS_OT_ARRAY, OC_S1, 0);
				if (src != 0) {
					D_ERROR("agg: SW oid[%d] set_oid rc=%d\n", i, src);
					continue;
				}
				struct pl_map *pl_map = pl_map_find(pool_uuid, oid);
				if (!pl_map) { D_ERROR("agg: SW pl_map_find NULL [%d]\n", i); continue; }
				struct daos_obj_md md = {0};
				md.omd_id = oid; md.omd_ver = 1;
				struct pl_obj_layout *layout = NULL;
				int prc = pl_obj_place(pl_map, 2, &md, 0, NULL, &layout);
				pl_map_decref(pl_map);
				if (prc != 0 || !layout) {
					D_ERROR("agg: SW pl_obj_place [%d] rc=%d\n", i, prc);
					continue;
				}
				/* OC_S1 → single shard, shard 0 */
				uint32_t tgt = layout->ol_shards[0].po_index;
				uint32_t shard = layout->ol_shards[0].po_shard;
				pl_obj_layout_free(layout);

				struct fetch_arg wa = { .cont = cont, .oid = oid,
							.id_shard = shard, .id_layout_ver = 2,
							.first_byte = 0xA5 };
				int drc = dss_ult_execute(write_one_ult, &wa, NULL, NULL,
							  DSS_XS_VOS, (int)tgt, 0);
				D_INFO("agg: SW[%d] oid=%lx/%lx tgt=%u shard=%u dispatch=%d worker=%d us=%lu\n",
				       i, oid.hi, oid.lo, tgt, shard, drc, wa.rc, wa.elapsed_us);
				if (drc == 0 && wa.rc == 0) {
					/* readback */
					struct fetch_arg ra = { .cont = cont, .oid = oid,
								.id_shard = shard, .id_layout_ver = 2 };
					(void)dss_ult_execute(fetch_one_ult, &ra, NULL, NULL,
							      DSS_XS_VOS, (int)tgt, 0);
					D_INFO("agg: SW[%d] READBACK rc=%d first=0x%02x (expect 0xa5) us=%lu\n",
					       i, ra.rc, ra.first_byte, ra.elapsed_us);
					if (ra.rc == 0 && ra.first_byte == 0xA5) ok++;
				}
			}
			D_INFO("agg: SELFWRITE DONE success=%d/16\n", ok);
			goto bench_done;
		}
	}

	/* ===================================================================
	 * PHASE 2e: 16-way parallel benchmark (write or read phase)
	 * Phase selected by /tmp/agg_phase file: "write" or "read"
	 * =================================================================== */
	{
		FILE *bench_f = fopen(AGG_BENCH_OID_FILE, "rb");
		if (bench_f) {
			uint64_t cnt;
			if (fread(&cnt, sizeof(cnt), 1, bench_f) != 1) {
				D_ERROR("agg: BENCH failed to read count\n");
				fclose(bench_f);
			} else {
				daos_obj_id_t *oids = calloc(cnt, sizeof(daos_obj_id_t));
				uint64_t loaded = 0;
				for (uint64_t i = 0; i < cnt; ++i) {
					if (fread(&oids[i], sizeof(daos_obj_id_t), 1, bench_f) != 1) break;
					uint32_t nl;
					if (fread(&nl, sizeof(nl), 1, bench_f) != 1) break;
					char skip[64];
					if (nl > sizeof(skip)) nl = sizeof(skip);
					if (fread(skip, 1, nl, bench_f) != nl) break;
					loaded++;
				}
				fclose(bench_f);
				D_INFO("agg: BENCH loaded %lu/%lu OIDs from %s\n",
				       loaded, cnt, AGG_BENCH_OID_FILE);

				/* Placement resolution (Option C) per OID */
				uuid_t pool_uuid;
				uuid_parse(AGG_POOL_UUID, pool_uuid);
				int *tgts = calloc(loaded, sizeof(int));
				for (uint64_t i = 0; i < loaded; ++i) {
					struct pl_map *pl_map = pl_map_find(pool_uuid, oids[i]);
					if (!pl_map) { tgts[i] = -1; continue; }
					struct daos_obj_md md = {0};
					md.omd_id = oids[i]; md.omd_ver = 1;
					struct pl_obj_layout *layout = NULL;
					int prc = pl_obj_place(pl_map, 2, &md, 0, NULL, &layout);
					if (prc == 0 && layout) {
						tgts[i] = (int)layout->ol_shards[6].po_index;
						pl_obj_layout_free(layout);
					} else {
						tgts[i] = -1;
					}
					pl_map_decref(pl_map);
				}

				/* Read phase flag */
				char phase[16] = "read";
				FILE *pf = fopen("/tmp/agg_phase", "r");
				if (pf) {
					if (fgets(phase, sizeof(phase), pf)) {
						for (int i = 0; phase[i]; ++i)
							if (phase[i]=='\n' || phase[i]=='\r') phase[i]=0;
					}
					fclose(pf);
				}
				int do_write = (strcmp(phase, "write") == 0);

				/* Phase 1 cap: env AGG_BENCH_MAX_N bounds the loop so we can
				 * validate single-OID writes before scaling to 2048. */
				uint64_t bench_max = loaded;
				const char *cap = getenv("AGG_BENCH_MAX_N");
				if (cap) {
					uint64_t v = strtoull(cap, NULL, 10);
					if (v > 0 && v < bench_max) bench_max = v;
				}
				D_INFO("agg: BENCH phase='%s' do_write=%d max_n=%lu loaded=%lu\n",
				       phase, do_write, bench_max, loaded);

				/* TRUE single-thread mode: each op via synchronous dss_ult_execute.
				 * Only one ULT active across the whole benchmark — WAL-safe. */
				uint64_t *flat = calloc(loaded, sizeof(uint64_t));
				uint64_t total_success = 0;
				struct timespec ws, we;
				clock_gettime(CLOCK_MONOTONIC, &ws);
				for (uint64_t i = 0; i < bench_max && !g_stop; ++i) {
					if (tgts[i] < 0) continue;
					struct fetch_arg fa = {.cont = cont, .oid = oids[i],
							       .id_shard = 6, .id_layout_ver = 2,
							       .first_byte = 0xBC};
					int drc;
					if (do_write)
						drc = dss_ult_execute(write_one_ult, &fa, NULL, NULL,
								      DSS_XS_VOS, tgts[i], 0);
					else
						drc = dss_ult_execute(fetch_one_ult, &fa, NULL, NULL,
								      DSS_XS_VOS, tgts[i], 0);
					if (drc == 0 && fa.rc == 0)
						flat[total_success++] = fa.elapsed_us;
				}
				clock_gettime(CLOCK_MONOTONIC, &we);
				uint64_t wall_us = (we.tv_sec - ws.tv_sec) * 1000000ULL +
						   (we.tv_nsec - ws.tv_nsec) / 1000;

				/* Sort */
				for (uint64_t i = 1; i < total_success; ++i) {
					uint64_t v = flat[i]; int64_t j = (int64_t)i - 1;
					while (j >= 0 && flat[j] > v) { flat[j + 1] = flat[j]; j--; }
					flat[j + 1] = v;
				}
				uint64_t p50 = total_success ? flat[total_success * 50 / 100] : 0;
				uint64_t p90 = total_success ? flat[total_success * 90 / 100] : 0;
				uint64_t p99 = total_success ? flat[total_success * 99 / 100] : 0;
				uint64_t lmin = total_success ? flat[0] : 0;
				uint64_t lmax = total_success ? flat[total_success - 1] : 0;
				uint64_t bytes = total_success * AGG_READ_SZ;
				double bw_mbs = bytes / 1048576.0 / (wall_us / 1000000.0);

				D_INFO("agg: BENCH phase=%s RESULT success=%lu/%lu wall=%luus throughput=%.1fMB/s mode=serial\n",
				       phase, total_success, loaded, wall_us, bw_mbs);
				D_INFO("agg: BENCH phase=%s LATENCY(us) min=%lu p50=%lu p90=%lu p99=%lu max=%lu\n",
				       phase, lmin, p50, p90, p99, lmax);

				free(flat);
				free(tgts);
				free(oids);
			}
		} else {
			D_INFO("agg: BENCH no %s, skipping\n", AGG_BENCH_OID_FILE);
		}
	}

bench_done:
	D_INFO("agg: bench thread done\n");
	return NULL;
}

static int agg_sidecar_init(void)
{
	D_INFO("agg_sidecar init\n");
	return 0;
}

static int agg_sidecar_setup(void)
{
	D_INFO("agg_sidecar setup - spawn bench\n");
	int rc = pthread_create(&g_bench_thread, NULL, bench_thread_fn, NULL);
	if (rc) { D_ERROR("pthread_create rc=%d\n", rc); return -DER_MISC; }
	return 0;
}

static int agg_sidecar_cleanup(void)
{
	g_stop = 1;
	if (g_bench_thread) pthread_join(g_bench_thread, NULL);
	if (g_map.oids) { free(g_map.oids); g_map.oids = NULL; }
	return 0;
}

static int agg_sidecar_fini(void)
{
	D_INFO("agg_sidecar fini\n");
	return 0;
}

struct dss_module agg_sidecar_module = {
	.sm_name	= "agg_sidecar",
	.sm_mod_id	= DAOS_AGG_SIDECAR_MODULE,
	.sm_ver		= 1,
	.sm_init	= agg_sidecar_init,
	.sm_setup	= agg_sidecar_setup,
	.sm_cleanup	= agg_sidecar_cleanup,
	.sm_fini	= agg_sidecar_fini,
	.sm_proto_count	= 0,
};
