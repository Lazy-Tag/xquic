/**
 * Expected-time-oriented reinjection control from Chorus (MobiCom '24).
 */

#include "src/transport/reinjection_control/xqc_reinj_chorus.h"

#include "src/transport/xqc_conn.h"
#include "src/transport/xqc_multipath.h"
#include "src/transport/xqc_packet_out.h"
#include "src/transport/xqc_reinjection.h"
#include "src/transport/xqc_send_ctl.h"
#include "src/transport/xqc_stream.h"

#define XQC_CHORUS_EXPECTED_TIME_BETA 0.9

typedef struct {
    xqc_connection_t *conn;
} xqc_chorus_reinj_ctl_t;

static size_t
xqc_chorus_reinj_ctl_size(void)
{
    return sizeof(xqc_chorus_reinj_ctl_t);
}

static void
xqc_chorus_reinj_ctl_init(void *reinj_ctl, xqc_connection_t *conn)
{
    ((xqc_chorus_reinj_ctl_t *)reinj_ctl)->conn = conn;
}

static xqc_bool_t
xqc_chorus_reinj_packet_eligible(xqc_packet_out_t *packet_out)
{
    return packet_out
           && (packet_out->po_frame_types & XQC_FRAME_BIT_STREAM)
           && !(packet_out->po_flag & XQC_POF_NOT_REINJECT)
           && !XQC_MP_PKT_REINJECTED(packet_out)
           && (packet_out->po_flag & XQC_POF_IN_FLIGHT);
}

static uint64_t
xqc_chorus_expected_time_us(xqc_connection_t *conn, xqc_stream_t *stream)
{
    (void)conn;
    return stream->chorus_expected_transmission_time_us;
}

static double
xqc_chorus_weighted_rtt_us(xqc_connection_t *conn, xqc_stream_t *stream)
{
    double weighted_rtt = 0.0;
    double ratio_sum = 0.0;
    for (uint32_t i = 0; i < 2; ++i) {
        double ratio = stream->chorus_path_ratios[i];
        if (!(ratio > 0.0)) continue;

        xqc_path_ctx_t *path =
            xqc_conn_find_path_by_path_id(conn, stream->chorus_path_ids[i]);
        if (!path || !path->path_send_ctl) continue;
        weighted_rtt += ratio * xqc_send_ctl_get_srtt(path->path_send_ctl);
        ratio_sum += ratio;
    }

    if (ratio_sum > 0.0) return weighted_rtt / ratio_sum;
    return (double)xqc_conn_get_min_srtt(conn, XQC_FALSE);
}

static xqc_bool_t
xqc_chorus_packet_list_has_stream(xqc_list_head_t *head,
                                  xqc_stream_id_t stream_id)
{
    xqc_list_head_t *pos, *next;
    xqc_packet_out_t *packet_out;
    xqc_list_for_each_safe(pos, next, head) {
        packet_out = xqc_list_entry(pos, xqc_packet_out_t, po_list);
        if (packet_out->po_stream_id == stream_id
            && (packet_out->po_frame_types & XQC_FRAME_BIT_STREAM))
        {
            return XQC_TRUE;
        }
    }
    return XQC_FALSE;
}

static xqc_bool_t
xqc_chorus_stream_has_unsent(xqc_connection_t *conn,
                             xqc_stream_id_t stream_id)
{
    xqc_send_queue_t *send_queue = conn->conn_send_queue;
    if (xqc_chorus_packet_list_has_stream(&send_queue->sndq_send_packets,
                                          stream_id)
        || xqc_chorus_packet_list_has_stream(
               &send_queue->sndq_send_packets_high_pri, stream_id))
    {
        return XQC_TRUE;
    }

    xqc_list_head_t *path_pos, *path_next;
    xqc_path_ctx_t *path;
    xqc_list_for_each_safe(path_pos, path_next, &conn->conn_paths_list) {
        path = xqc_list_entry(path_pos, xqc_path_ctx_t, path_list);
        if (xqc_chorus_packet_list_has_stream(
                &path->path_schedule_buf[XQC_SEND_TYPE_NORMAL], stream_id)
            || xqc_chorus_packet_list_has_stream(
                &path->path_schedule_buf[XQC_SEND_TYPE_NORMAL_HIGH_PRI],
                stream_id))
        {
            return XQC_TRUE;
        }
    }
    return XQC_FALSE;
}

static xqc_bool_t
xqc_chorus_reinj_can_reinject(void *reinj_ctl,
    xqc_packet_out_t *packet_out, xqc_reinjection_mode_t mode)
{
    if (mode != XQC_REINJ_UNACK_BEFORE_SCHED
        && mode != XQC_REINJ_UNACK_AFTER_SEND)
    {
        return XQC_FALSE;
    }
    if (!xqc_chorus_reinj_packet_eligible(packet_out)) {
        return XQC_FALSE;
    }

    xqc_chorus_reinj_ctl_t *ctl = reinj_ctl;
    xqc_connection_t *conn = ctl ? ctl->conn : NULL;
    if (!conn) {
        return XQC_FALSE;
    }

    xqc_stream_t *stream =
        xqc_find_stream_by_id(packet_out->po_stream_id, conn->streams_hash);
    if (!stream || !stream->stream_sent_fin
        || !xqc_list_empty(&stream->stream_send_queue)
        || xqc_chorus_stream_has_unsent(conn, stream->stream_id))
    {
        return XQC_FALSE;
    }

    uint64_t expected_time_us = xqc_chorus_expected_time_us(conn, stream);
    xqc_usec_t request_time = stream->chorus_request_received_time_us;
    if (expected_time_us == 0 || request_time == 0) {
        return XQC_FALSE;
    }

    double weighted_rtt_us = xqc_chorus_weighted_rtt_us(conn, stream);
    double deadline_us = XQC_CHORUS_EXPECTED_TIME_BETA * expected_time_us
                         - weighted_rtt_us;
    if (deadline_us < 0.0) deadline_us = 0.0;

    xqc_usec_t now = xqc_monotonic_timestamp();
    if (now < request_time || (double)(now - request_time) < deadline_us)
    {
        return XQC_FALSE;
    }

    xqc_log(conn->log, XQC_LOG_DEBUG,
            "|CHORUS RI|mode:%d|stream:%ui|path:%ui|expected_us:%ui|"
            "weighted_rtt_us:%.3f|deadline_us:%.3f|elapsed_us:%ui|",
            mode, packet_out->po_stream_id, packet_out->po_path_id,
            expected_time_us, weighted_rtt_us, deadline_us,
            now - request_time);
    return XQC_TRUE;
}

const xqc_reinj_ctl_callback_t xqc_chorus_reinj_ctl_cb = {
    .xqc_reinj_ctl_size         = xqc_chorus_reinj_ctl_size,
    .xqc_reinj_ctl_init         = xqc_chorus_reinj_ctl_init,
    .xqc_reinj_ctl_can_reinject = xqc_chorus_reinj_can_reinject,
};
