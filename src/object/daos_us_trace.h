/* SPDX-License-Identifier: Apache-2.0
 *
 * Microsecond-resolution wallclock event log for the DAOS object RW handler.
 * Joins against NIXL client traces via an opaque 64-bit nixl_req_id plumbed
 * through orw_comm_in.req_in_paddings[0] (see obj_rpc.h) from the NIXL
 * plugin (via daos_set_nixl_req_id in libdaos).
 *
 * Env-gated: DAOS_US_TRACE=1 enables emission; DAOS_US_TRACE_FILE overrides
 * the default /tmp/daos_trace_us.log. Zero material cost when disabled.
 *
 * Line format: "<ts_s.us> <tid> <nixl_req_id> <oid_hi>.<oid_lo> <event>"
 *   nixl_req_id is 0 when the RPC was not tagged by a NIXL client (e.g.
 *   metadata ops, housekeeping, RPCs from non-NIXL clients). We still log
 *   the OID so legacy time-window correlation remains possible.
 *
 * Thread-safety: file handle initialised once via pthread_once; fprintf on a
 * line-buffered FILE* is MT-safe on glibc (implicit flockfile per call).
 *
 * Usage (srv_obj.c only):
 *   #include "daos_us_trace.h"
 *   uint64_t nrid = (opc_get_rpc_ver(rpc->cr_opc) >= 10)
 *       ? ((struct obj_rw_v10_in *)orw)->orw_comm_in.req_in_paddings[0]
 *       : 0;
 *   DAOS_US("rpc_recv", nrid, orw->orw_oid.id_pub.hi, orw->orw_oid.id_pub.lo);
 */
#ifndef DAOS_US_TRACE_H
#define DAOS_US_TRACE_H

#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <pthread.h>
#include <sys/syscall.h>
#include <sys/time.h>
#include <unistd.h>

/* File-local statics: safe to include in exactly ONE translation unit. */
static FILE          *__daos_us_trace_fp = NULL;
static int            __daos_us_trace_enabled = -1;
static pthread_once_t __daos_us_trace_once = PTHREAD_ONCE_INIT;

static void
__daos_us_trace_init(void)
{
	const char *v = getenv("DAOS_US_TRACE");
	__daos_us_trace_enabled = (v != NULL && v[0] != '\0' && v[0] != '0') ? 1 : 0;
	if (!__daos_us_trace_enabled)
		return;
	const char *path = getenv("DAOS_US_TRACE_FILE");
	if (path == NULL || path[0] == '\0')
		path = "/tmp/daos_trace_us.log";
	__daos_us_trace_fp = fopen(path, "a");
	if (__daos_us_trace_fp != NULL)
		setvbuf(__daos_us_trace_fp, NULL, _IOLBF, 0);
}

static inline void
daos_us_trace_emit(const char *event, uint64_t nixl_req_id,
		   uint64_t oid_hi, uint64_t oid_lo)
{
	pthread_once(&__daos_us_trace_once, __daos_us_trace_init);
	if (__daos_us_trace_enabled != 1 || __daos_us_trace_fp == NULL)
		return;
	struct timeval tv;
	gettimeofday(&tv, NULL);
	long tid = (long)syscall(SYS_gettid);
	fprintf(__daos_us_trace_fp, "%ld.%06ld %ld %lu %lu.%lu %s\n",
		(long)tv.tv_sec, (long)tv.tv_usec, tid,
		(unsigned long)nixl_req_id,
		(unsigned long)oid_hi, (unsigned long)oid_lo, event);
}

/* Full 4-arg form: (event, nixl_req_id, oid_hi, oid_lo). */
#define DAOS_US(ev, rid, hi, lo) daos_us_trace_emit((ev), (rid), (hi), (lo))

#endif /* DAOS_US_TRACE_H */
