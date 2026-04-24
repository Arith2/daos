/* SPDX-License-Identifier: Apache-2.0
 *
 * Thread-local NIXL request ID plumbing for libdaos.
 *
 * The NIXL plugin calls daos_set_nixl_req_id() on its executor thread just
 * before invoking dfs_read/dfs_write. The value is stashed in a TLS variable
 * and consumed by cli_shard.c when it builds the next obj_rw RPC — it's
 * copied into orw_v10->orw_comm_in.req_in_paddings[0] and travels over the
 * wire to the DAOS server. The server's ds_obj_rw_handler can then read it
 * from the inbound RPC struct and stamp it on every DAOS_US trace line, so
 * (client, server) events for the same user request can be joined by exact
 * equality instead of fuzzy time-windowing.
 *
 * Pass 0 to clear the thread-local after the DAOS call returns.
 *
 * Why TLS: dfs_read/dfs_write with a NULL event argument is synchronous —
 * the call-chain runs on the caller's pthread all the way down to
 * obj_shard_rw_prep (cli_shard.c), so TLS state set here is observed there.
 * For async mode a different mechanism would be needed; not in scope.
 *
 * Why paddings[0]: req_in_paddings[4] is reserved-for-extension in
 * daos_req_comm_in (rpc.h) and is already serialised through CRT — so no
 * wire-protocol bump is needed, and legacy RPCs whose client didn't call
 * daos_set_nixl_req_id() transparently carry 0.
 */
#ifndef DAOS_NIXL_REQ_ID_H
#define DAOS_NIXL_REQ_ID_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

void     daos_set_nixl_req_id(uint64_t id);
uint64_t daos_get_nixl_req_id(void);

/*
 * NIXL server-side aggregation recipe.
 *
 * When set (chunk_count != 0), the next obj_rw RPC built on this thread
 * carries a compact (count, chunk_bs, T, IOD) recipe in
 * orw_comm_in.req_in_paddings[1..2]. The DAOS server's ds_obj_rw_handler
 * treats the incoming request as an aggregate read/write: the target OID
 * encodes a key prefix (orw->orw_oid.id_pub.lo == FNV1a(prefix)) and the
 * handler synthesizes chunk OIDs as
 *   chunk_oid_i.lo = FNV1a_extend(prefix_lo, "_<i>")
 *   chunk_oid_i.hi = hashoid_oid_hi_user(T, IOD, chunk_bs)
 * then fetches / stores each chunk and stitches the result into a single
 * bulk transfer back to the client. The client sees the aggregate as a
 * single object of size count*chunk_bs bytes; no per-chunk round-trips.
 *
 * Pass (0,0,0,0) to clear the recipe on this thread.
 *
 * Packing in paddings (server must decode identically):
 *   paddings[1] = (chunk_count << 32) | chunk_bs
 *   paddings[2] = (T            << 32) | IOD
 * paddings[1] == 0 signals "not an aggregate RPC" and the server skips
 * the aggregate path entirely, preserving backward compatibility.
 */
void     daos_set_nixl_agg_recipe(uint32_t chunk_count,
				   uint32_t chunk_bs,
				   uint32_t hashoid_T,
				   uint32_t hashoid_IOD);
void     daos_get_nixl_agg_recipe(uint64_t *packed1_out,
				   uint64_t *packed2_out);

#ifdef __cplusplus
}
#endif

#endif /* DAOS_NIXL_REQ_ID_H */
