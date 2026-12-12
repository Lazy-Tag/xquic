/** Internal interfaces shared by the weighted stream policies. */
#ifndef XQC_WEIGHT_STREAM_INTERNAL_H
#define XQC_WEIGHT_STREAM_INTERNAL_H

#include "xqc_weighted_stream_scheduler.h"
#include "xqc_weight_stream_config.h"
#include "src/common/xqc_config.h"
#include "src/transport/xqc_packet_out.h"
#include "src/transport/xqc_send_queue.h"
#include "src/transport/xqc_send_ctl.h"
#include "src/transport/xqc_stream.h"

#include <math.h>
#include <stdint.h>
#include <string.h>

typedef struct {
    xqc_stream_t *streams[XQC_QOE_MAX_STREAM];
    uint32_t indices[XQC_QOE_MAX_STREAM];
    double weights[XQC_QOE_MAX_STREAM];
    double total_weight;
    uint32_t n;
} xqc_qoe_active_set_t;

/* Small per-packet helpers remain visible to each policy's compiler. */
static inline xqc_bool_t
xqc_conn_qoe_stream_available(const xqc_stream_t *stream)
{
    return stream
           && !xqc_get_stream_type(stream->stream_id)
           && !stream->stream_sent_fin;
}

static inline xqc_bool_t
xqc_conn_qoe_stream_sendable(const xqc_stream_t *stream)
{
    return xqc_conn_qoe_stream_available(stream)
           && stream->stream_weight > XQC_QOE_EPS
           && !xqc_list_empty(&stream->stream_send_queue);
}

static inline int
xqc_conn_qoe_sched_find_stream(const xqc_conn_qoe_sched_t *sched,
                               uint64_t stream_id)
{
    if (!sched) {
        return -1;
    }

    uint32_t n = sched->n;
    if (n > XQC_QOE_MAX_STREAM) {
        n = XQC_QOE_MAX_STREAM;
    }

    for (uint32_t i = 0; i < n; ++i) {
        if (sched->stream_ids[i] == stream_id) {
            return (int)i;
        }
    }

    return -1;
}

static inline uint32_t
xqc_qoe_packet_quantum(const xqc_connection_t *conn)
{
    uint32_t quantum = conn ? conn->conn_settings.max_pkt_out_size : 0;
    if (quantum == 0 && conn) {
        quantum = conn->pkt_out_size;
    }
    if (quantum == 0) {
        quantum = XQC_PACKET_OUT_SIZE;
    }

    return quantum;
}

static inline void
xqc_qoe_collect_active(xqc_connection_t *conn, uint32_t excluded_mask,
    xqc_stream_t *sender, xqc_qoe_active_set_t *active)
{
    active->n = 0;
    active->total_weight = 0.0;
    xqc_conn_qoe_sched_t *sched = &conn->conn_qoe_sched;
    uint32_t n = xqc_min(sched->n, XQC_QOE_MAX_STREAM);
    for (uint32_t i = 0; i < n; ++i) {
        if (excluded_mask & (1U << i)) {
            continue;
        }
        xqc_stream_t *stream =
            xqc_find_stream_by_id(sched->stream_ids[i], conn->streams_hash);
        /* A just-drained sender participates in its final byte accounting. */
        if (!stream || !(stream->stream_weight > XQC_QOE_EPS)
            || (stream != sender && !xqc_conn_qoe_stream_sendable(stream)))
        {
            continue;
        }
        uint32_t a = active->n++;
        active->streams[a] = stream;
        active->indices[a] = i;
        active->weights[a] = stream->stream_weight;
        active->total_weight += stream->stream_weight;
    }
}

void
xqc_conn_qoe_sched_log_timestamp(char *buf, size_t len);

#if XQC_QOE_SCHED_PACKET_LOG
void
xqc_conn_qoe_log_scheduled_packets(xqc_connection_t *conn,
                                   xqc_stream_t *stream,
                                   xqc_path_ctx_t *path,
                                   int packets, uint32_t bytes,
                                   const char *mode);
#else
static inline void
xqc_conn_qoe_log_scheduled_packets(xqc_connection_t *conn,
                                   xqc_stream_t *stream,
                                   xqc_path_ctx_t *path,
                                   int packets, uint32_t bytes,
                                   const char *mode)
{
}
#endif

void
xqc_qoe_sched_sync(xqc_connection_t *conn);

size_t
xqc_conn_qoe_collect_sendable_streams(xqc_connection_t *conn,
                                      xqc_stream_t **streams);

uint32_t
xqc_conn_qoe_drain_old_backlog(xqc_connection_t *conn, uint32_t packet_budget,
                               xqc_bool_t use_ds_paths);

void
xqc_conn_qoe_clear_path_ratios(xqc_stream_t *stream);

void
xqc_conn_qoe_clear_all_path_ratios(xqc_connection_t *conn);

void
xqc_conn_qoe_build_zero_sched_diag(xqc_connection_t *conn, char *buf,
                                   size_t len);

int
xqc_wrr_schedule(xqc_connection_t *conn, uint32_t packet_limit);

void
xqc_conn_qoe_record_path_bytes(xqc_connection_t *conn,
                               xqc_stream_t *sent_stream,
                               xqc_path_ctx_t *path, uint32_t bytes);

xqc_bool_t
xqc_conn_qoe_path_available(const xqc_path_ctx_t *path);

uint64_t
xqc_conn_qoe_path_send_budget(const xqc_path_ctx_t *path);

double
xqc_conn_qoe_data_owd_us(const xqc_path_ctx_t *path);

uint32_t
xqc_conn_qoe_fill_zero_weight_backlog(xqc_connection_t *conn,
                                      uint32_t packet_budget);

xqc_path_ctx_t *
xqc_conn_qoe_ratio_fallback_path(xqc_connection_t *conn,
                                 xqc_stream_t *stream);

int
xqc_ds_schedule(xqc_connection_t *conn);

int
xqc_ds_schedule_fifo(xqc_connection_t *conn);

xqc_stream_t *
xqc_ds_pick_stream(xqc_connection_t *conn, xqc_path_ctx_t *path,
    uint32_t excluded_mask, int *sched_idx);

double
xqc_conn_qoe_path_bw_bytesps(const xqc_path_ctx_t *path);

/* -1 keeps the original DS traversal; otherwise returns scheduled packets. */
int
xqc_ds_arrival_schedule(xqc_connection_t *conn);

int
xqc_ds_compute_path_ratios(xqc_connection_t *conn);

#endif
