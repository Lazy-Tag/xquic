/**
 * @copyright Copyright (c) 2022, Alibaba Group Holding Limited
 */

#include "xqc_weight_stream_internal.h"

/* Default weighted round robin, retaining byte-deficit replenishment. */
#include <limits.h>

static uint32_t
xqc_wrr_credit_index(xqc_connection_t *conn)
{
    xqc_bool_t used[XQC_MAX_PATHS_COUNT] = {XQC_FALSE};
    if (conn) {
        xqc_list_head_t *pos, *next;
        xqc_path_ctx_t *candidate;
        xqc_list_for_each_safe(pos, next, &conn->conn_paths_list) {
            candidate = xqc_list_entry(pos, xqc_path_ctx_t, path_list);
            if (candidate->path_id < XQC_MAX_PATHS_COUNT) {
                used[candidate->path_id] = XQC_TRUE;
            }
        }
    }

    for (uint32_t i = 0; i < XQC_MAX_PATHS_COUNT; ++i) {
        if (!used[i]) {
            return i;
        }
    }

    return 0;
}

static xqc_stream_t *
xqc_wrr_pick_stream(xqc_connection_t *conn, uint32_t credit_idx,
    uint32_t excluded_mask, xqc_bool_t replenish, int *sched_idx)
{
    *sched_idx = -1;
    xqc_qoe_active_set_t active;
    xqc_qoe_collect_active(conn, excluded_mask, NULL, &active);
    if (!(active.total_weight > XQC_QOE_EPS)) {
        return NULL;
    }

    uint32_t quantum = xqc_qoe_packet_quantum(conn);
    double *credit = conn->conn_qoe_sched.deficit[credit_idx];
    xqc_stream_t *best = NULL;
    double best_credit = 0.0;
    for (uint32_t a = 0; a < active.n; ++a) {
        uint32_t i = active.indices[a];
        int64_t add = (int64_t)(quantum * (active.weights[a]
                                / active.total_weight) + 0.5);
        add = xqc_max(add, 1);
        if (replenish && credit[i] <= INT64_MAX - add) {
            credit[i] += add;
        }
        if (!best || credit[i] > best_credit) {
            best = active.streams[a];
            best_credit = credit[i];
            *sched_idx = (int)i;
        }
    }
    return best;
}

int
xqc_wrr_schedule(xqc_connection_t *conn, uint32_t packet_limit)
{
    if (!conn) {
        return 0;
    }
    int scheduled = 0;
    uint32_t credit_idx = xqc_wrr_credit_index(conn);
    while (packet_limit == 0 || (uint32_t)scheduled < packet_limit) {
        uint32_t excluded = 0;
        xqc_bool_t replenish = XQC_TRUE;
        for (;;) {
            int idx;
            xqc_stream_t *stream = xqc_wrr_pick_stream(
                conn, credit_idx, excluded, replenish, &idx);
            replenish = XQC_FALSE;
            if (!stream) {
                return scheduled;
            }
            uint32_t bytes = 0;
            int ret = xqc_conn_schedule_packets_limited(conn,
                &stream->stream_send_queue, XQC_TRUE, XQC_SEND_TYPE_NORMAL,
                NULL, 1, &bytes);
            if (ret < 0) {
                return scheduled;
            }
            if (ret == 0) {
                excluded |= 1U << (uint32_t)idx;
                continue;
            }
            if (bytes == 0) {
                bytes = xqc_qoe_packet_quantum(conn);
            }
            conn->conn_qoe_sched.deficit[credit_idx][idx] -= (int64_t)bytes;
            xqc_conn_qoe_log_scheduled_packets(conn, stream, NULL, ret, bytes, "qoe");
            scheduled += ret;
            break;
        }
    }
    return scheduled;
}
