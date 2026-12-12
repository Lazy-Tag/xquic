/**
 * @copyright Copyright (c) 2022, Alibaba Group Holding Limited
 */

#include "xqc_weight_stream_internal.h"

/* Shared stream state, backlog handling, and diagnostics. */
#include <stdio.h>
#include <stdarg.h>
#include <sys/time.h>
#include <time.h>

void
xqc_conn_qoe_sched_log_timestamp(char *buf, size_t len)
{
    struct timeval tv;
    struct tm tm_buf;

    gettimeofday(&tv, NULL);
    localtime_r(&tv.tv_sec, &tm_buf);
    snprintf(buf, len, "%02d:%02d:%06ld",
             tm_buf.tm_min, tm_buf.tm_sec, (long)tv.tv_usec);
}

static void
xqc_conn_qoe_diag_append(char *buf, size_t len, size_t *off,
                         const char *fmt, ...)
{
    if (!buf || !off || *off >= len) {
        return;
    }

    va_list args;
    va_start(args, fmt);
    int n = vsnprintf(buf + *off, len - *off, fmt, args);
    va_end(args);

    if (n < 0) {
        return;
    }
    if ((size_t)n >= len - *off) {
        *off = len - 1;
        return;
    }
    *off += (size_t)n;
}

#if XQC_QOE_SCHED_PACKET_LOG
void
xqc_conn_qoe_log_scheduled_packets(xqc_connection_t *conn,
                                   xqc_stream_t *stream,
                                   xqc_path_ctx_t *path,
                                   int packets, uint32_t bytes,
                                   const char *mode)
{
    static uint64_t log_seq = 0;

    if (!XQC_QOE_SCHED_PACKET_LOG
        || !conn || !stream || conn->conn_type != XQC_CONN_TYPE_SERVER
        || packets <= 0)
    {
        return;
    }

    log_seq++;
    if (XQC_QOE_SCHED_PACKET_LOG_EVERY > 1
        && log_seq % XQC_QOE_SCHED_PACKET_LOG_EVERY != 0)
    {
        return;
    }

    char ts[32];
    char path_buf[32];
    double path_ratio = 1.0;
    xqc_conn_qoe_sched_log_timestamp(ts, sizeof(ts));
    if (path) {
        snprintf(path_buf, sizeof(path_buf), "%llu",
                 (unsigned long long)path->path_id);
        if (path->path_id < XQC_MAX_PATHS_COUNT) {
            path_ratio = stream->stream_path_ratios[path->path_id];
        }
    } else {
        snprintf(path_buf, sizeof(path_buf), "any");
    }

    xqc_log(conn->log, XQC_LOG_REPORT,
           "|[%s SERVER QoE Sched] mode=%s version=%ui stream=%ui"
           " path=%s packets=%d bytes=%ud weight=%.3f path_ratio=%.3f|",
           ts, mode ? mode : "qoe",
           conn->conn_qoe_state.allocation_version,
           stream->stream_id, path_buf, packets, bytes,
           stream->stream_weight, path_ratio);
}
#endif



void
xqc_qoe_sched_sync(xqc_connection_t *conn)
{
    if (!conn) {
        return;
    }

    xqc_conn_qoe_sched_t old = conn->conn_qoe_sched;
    xqc_conn_qoe_sched_t next_sched;
    memset(&next_sched, 0, sizeof(next_sched));
    next_sched.allocation_version = conn->conn_qoe_state.allocation_version;
    xqc_list_head_t *pos, *next;
    xqc_stream_t *stream;
    xqc_list_for_each_safe(pos, next, &conn->conn_all_streams) {
        stream = xqc_list_entry(pos, xqc_stream_t, all_stream_list);
        if (!xqc_conn_qoe_stream_available(stream)
            || !(stream->stream_weight > XQC_QOE_EPS))
        {
            continue;
        }
        if (next_sched.n >= XQC_QOE_MAX_STREAM) {
            continue;
        }

        uint32_t dst = next_sched.n++;
        next_sched.stream_ids[dst] = stream->stream_id;

        int old_idx = xqc_conn_qoe_sched_find_stream(&old,
                                                     stream->stream_id);
        if (old_idx >= 0) {
            for (uint32_t p = 0; p < XQC_MAX_PATHS_COUNT; ++p) {
                next_sched.deficit[p][dst] = old.deficit[p][old_idx];
            }
        }
    }

    conn->conn_qoe_sched = next_sched;
}

size_t
xqc_conn_qoe_collect_sendable_streams(xqc_connection_t *conn,
                                      xqc_stream_t **streams)
{
    size_t n = 0;
    xqc_conn_qoe_sched_t *sched = &conn->conn_qoe_sched;
    uint32_t sched_n = sched->n > XQC_QOE_MAX_STREAM
                       ? XQC_QOE_MAX_STREAM : sched->n;
    for (uint32_t i = 0; i < sched_n; ++i) {
        xqc_stream_t *stream =
            xqc_find_stream_by_id(sched->stream_ids[i], conn->streams_hash);
        if (!xqc_conn_qoe_stream_sendable(stream)) {
            continue;
        }

        streams[n++] = stream;
    }

    return n;
}

uint32_t
xqc_conn_qoe_drain_old_backlog(xqc_connection_t *conn, uint32_t packet_budget,
                               xqc_bool_t use_ds_paths)
{
    if (!conn || packet_budget == 0) {
        return 0;
    }

    uint32_t scheduled = 0;
    xqc_bool_t progressed;

    do {
        progressed = XQC_FALSE;
        xqc_list_head_t *pos, *next;
        xqc_stream_t *stream;
        xqc_list_for_each_safe(pos, next, &conn->conn_all_streams) {
            stream = xqc_list_entry(pos, xqc_stream_t, all_stream_list);
            if (!xqc_conn_qoe_stream_available(stream)
                || xqc_list_empty(&stream->stream_send_queue))
            {
                continue;
            }
            if (stream->qoe_video_index >= 0
                && !xqc_stream_qoe_video_is_head(stream))
            {
                continue;
            }

            xqc_path_ctx_t *fallback_path = NULL;
            if (use_ds_paths) {
                fallback_path =
                    xqc_conn_qoe_ratio_fallback_path(conn, stream);
                if (!fallback_path) {
                    continue;
                }
            }

            uint32_t scheduled_bytes = 0;
            int ret = xqc_conn_schedule_packets_limited(
                conn, &stream->stream_send_queue, XQC_TRUE,
                XQC_SEND_TYPE_NORMAL, fallback_path, 1, &scheduled_bytes);
            if (ret <= 0) {
                continue;
            }

            xqc_conn_qoe_record_path_bytes(conn, stream, fallback_path,
                                           scheduled_bytes);
            xqc_conn_qoe_log_scheduled_packets(conn, stream, fallback_path,
                                               ret, scheduled_bytes, "fallback");
            scheduled += (uint32_t)ret;
            progressed = XQC_TRUE;
            if (scheduled >= packet_budget) {
                return scheduled;
            }
        }
    } while (progressed);

    return scheduled;
}

void
xqc_conn_qoe_clear_path_ratios(xqc_stream_t *stream)
{
    if (!stream) {
        return;
    }

    for (uint32_t i = 0; i < XQC_MAX_PATHS_COUNT; ++i) {
        stream->stream_path_ratios[i] = 0.0;
    }
}

void
xqc_conn_qoe_clear_all_path_ratios(xqc_connection_t *conn)
{
    if (!conn) {
        return;
    }

    xqc_list_head_t *pos, *next;
    xqc_stream_t *stream;
    xqc_list_for_each_safe(pos, next, &conn->conn_all_streams) {
        stream = xqc_list_entry(pos, xqc_stream_t, all_stream_list);
        if (xqc_conn_qoe_stream_available(stream)) {
            xqc_conn_qoe_clear_path_ratios(stream);
        }
    }
}

void
xqc_conn_qoe_build_zero_sched_diag(xqc_connection_t *conn, char *buf,
                                   size_t len)
{
    if (!conn || !buf || len == 0) {
        return;
    }

    buf[0] = '\0';
    size_t off = 0;
    uint32_t quantum = xqc_qoe_packet_quantum(conn);
    uint32_t qoe_backlog = 0;
    uint32_t fallback_backlog = 0;
    uint32_t paths_with_cwnd = 0;
    uint32_t paths_with_qoe_cwnd = 0;

    xqc_conn_qoe_sched_t *sched = &conn->conn_qoe_sched;
    uint32_t n = sched->n;
    if (n > XQC_QOE_MAX_STREAM) {
        n = XQC_QOE_MAX_STREAM;
    }

    for (uint32_t i = 0; i < n; ++i) {
        xqc_stream_t *stream =
            xqc_find_stream_by_id(sched->stream_ids[i], conn->streams_hash);
        if (!xqc_conn_qoe_stream_sendable(stream))
        {
            continue;
        }
        qoe_backlog++;
    }

    xqc_list_head_t *pos, *next;
    xqc_stream_t *stream;
    xqc_list_for_each_safe(pos, next, &conn->conn_all_streams) {
        stream = xqc_list_entry(pos, xqc_stream_t, all_stream_list);
        if (!xqc_conn_qoe_stream_available(stream)
            || xqc_list_empty(&stream->stream_send_queue))
        {
            continue;
        }
        if (stream->qoe_video_index >= 0
            && !xqc_stream_qoe_video_is_head(stream))
        {
            continue;
        }
        fallback_backlog++;
    }

    xqc_conn_qoe_diag_append(
        buf, len, &off, "mode=%s qoe_backlog=%u fallback_backlog=%u quantum=%u",
        conn->conn_settings.mp_scheduler_t ? "ds" : "ss",
        qoe_backlog, fallback_backlog, quantum);

    xqc_path_ctx_t *path;
    xqc_list_for_each_safe(pos, next, &conn->conn_paths_list) {
        path = xqc_list_entry(pos, xqc_path_ctx_t, path_list);
        if (!xqc_conn_qoe_path_available(path) || !path->path_send_ctl) {
            continue;
        }

        xqc_send_ctl_t *ctl = path->path_send_ctl;
        uint64_t cwnd = 0;
        if (ctl->ctl_cong && ctl->ctl_cong_callback
            && ctl->ctl_cong_callback->xqc_cong_ctl_get_cwnd)
        {
            cwnd = ctl->ctl_cong_callback->xqc_cong_ctl_get_cwnd(
                ctl->ctl_cong);
        }
        uint64_t avail = xqc_conn_qoe_path_send_budget(path);
        uint32_t qoe_path_backlog = qoe_backlog;

        if (avail > 0) {
            paths_with_cwnd++;
            if (qoe_path_backlog > 0) {
                paths_with_qoe_cwnd++;
            }
        }

        xqc_conn_qoe_diag_append(
            buf, len, &off,
            " | p%llu avail=%llu cwnd=%llu inflight=%u sched=%u qoe_path=%u",
            (unsigned long long)path->path_id,
            (unsigned long long)avail,
            (unsigned long long)cwnd,
            ctl->ctl_bytes_in_flight,
            path->path_schedule_bytes,
            qoe_path_backlog);
    }

    const char *reason = "scheduler_rejected_or_pacing";
    if (qoe_backlog == 0 && fallback_backlog > 0) {
        reason = "no_positive_qoe_backlog";
    } else if (paths_with_cwnd == 0) {
        reason = "no_cwnd_budget";
    } else if (paths_with_qoe_cwnd == 0) {
        reason = "no_qoe_stream_on_path_with_cwnd";
    }

    xqc_conn_qoe_diag_append(buf, len, &off, " reason=%s", reason);
}
