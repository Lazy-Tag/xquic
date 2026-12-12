/**
 * @copyright Copyright (c) 2022, Alibaba Group Holding Limited
 */

#include "xqc_stream_frame_test.h"
#include <CUnit/CUnit.h>
#include "src/transport/xqc_conn.h"
#include "src/transport/xqc_engine.h"
#include "src/transport/xqc_frame.h"
#include "src/transport/xqc_stream.h"
#include "src/transport/xqc_defs.h"
#include "src/transport/xqc_send_ctl.h"
#include "xqc_common_test.h"
#include <math.h>

static void
test_received_bandwidth(void)
{
    xqc_connection_t *conn = test_engine_connect();
    CU_ASSERT_PTR_NOT_NULL_FATAL(conn);
    xqc_stream_t *stream = xqc_stream_create_with_direction(conn, XQC_STREAM_BIDI, NULL);
    CU_ASSERT_PTR_NOT_NULL_FATAL(stream);
    /* Overlapping and out-of-order data counts once, before application reads. */
    const unsigned offsets[] = {10, 20, 15, 0, 0, 50, 30};
    const unsigned lengths[] = {10, 10, 20, 15, 35, 10, 25};
    const uint64_t totals[] = {10, 20, 25, 35, 35, 45, 60};
    for (unsigned i = 0; i < sizeof(offsets) / sizeof(offsets[0]); ++i) {
        unsigned char data[64] = {0x0e, (unsigned char)stream->stream_id,
                                  (unsigned char)offsets[i], (unsigned char)lengths[i]};
        xqc_packet_in_t packet = {0};
        packet.pi_pkt.pkt_type = XQC_PTYPE_SHORT_HEADER;
        packet.pi_pkt.pkt_num = i;
        packet.pos = data;
        packet.last = data + 4 + lengths[i];
        packet.buf_size = 4 + lengths[i];
        CU_ASSERT(xqc_process_stream_frame(conn, &packet) == XQC_OK);
        CU_ASSERT(conn->conn_initial_path->path_recv_unique_for_bw_calc == totals[i]);
        CU_ASSERT(stream->stream_data_in.next_read_offset == 0);
    }
    xqc_path_ctx_t *path = conn->conn_initial_path;
    xqc_send_ctl_t *ctl = path->path_send_ctl;
    xqc_timer_t *timer = &ctl->path_timer_manager.timer[XQC_TIMER_BANDWIDTH_CALCULATE];
    uint64_t bps = 0;
    CU_ASSERT(path->path_recv_unique_for_bw_calc == 60);
    CU_ASSERT(xqc_conn_get_received_bandwidth(conn, &bps) == 0);
    CU_ASSERT(bps == 0);

    /* Exercise the real path timer, including a delayed first expiry (> 1s).
     * The old integer reciprocal yielded zero for this interval. */
    path->path_bandwidth_sample_time = 1000000;
    ctl->ctl_srtt = 100000;
    path->path_recv_or_send_for_bw_calc = 240000;
    path->path_recv_unique_for_bw_calc = 150000;
    timer->timeout_cb(XQC_TIMER_BANDWIDTH_CALCULATE, 2500000, ctl);
    CU_ASSERT(path->path_last_bandwidth == 1280000);
    CU_ASSERT(path->path_recv_bandwidth == 800000);
    CU_ASSERT(path->path_recv_unique_for_bw_calc == 0);
    CU_ASSERT(path->path_bandwidth_sample_time == 2500000);
    CU_ASSERT(timer->expire_time == 2600000); /* per RTT, not RTT/4 */
    CU_ASSERT(xqc_conn_get_received_bandwidth(conn, &bps) == 1);
    CU_ASSERT(bps == 800000);

    /* Any number of SMDP/metadata reads leaves the timer and byte window intact. */
    path->path_recv_unique_for_bw_calc = 10000;
    for (unsigned i = 0; i < 100; ++i) {
        CU_ASSERT(xqc_conn_get_received_bandwidth(conn, &bps) == 1);
        CU_ASSERT(bps == 800000);
    }
    CU_ASSERT(path->path_recv_unique_for_bw_calc == 10000);
    CU_ASSERT(timer->expire_time == 2600000);
    timer->timeout_cb(XQC_TIMER_BANDWIDTH_CALCULATE, 2600000, ctl);
    CU_ASSERT(path->path_recv_bandwidth == 800000); /* constant rate */

    /* Empty timer windows decay the estimate even when SMDP never reads it. */
    timer->timeout_cb(XQC_TIMER_BANDWIDTH_CALCULATE, 2700000, ctl);
    CU_ASSERT_DOUBLE_EQUAL(path->path_recv_bandwidth, 800000.0 * exp(-1.0), 1.0);
    for (unsigned i = 1; i <= 30; ++i) {
        timer->timeout_cb(XQC_TIMER_BANDWIDTH_CALCULATE, 2700000 + i * 100000, ctl);
    }
    CU_ASSERT(xqc_conn_get_received_bandwidth(conn, &bps) == 1);
    CU_ASSERT(bps == 0);

    /* Same-time expiry keeps bytes; changed RTT controls the next deadline. */
    ctl->ctl_srtt = 250000;
    path->path_recv_unique_for_bw_calc = 12500;
    timer->timeout_cb(XQC_TIMER_BANDWIDTH_CALCULATE, 5700000, ctl);
    CU_ASSERT(path->path_recv_unique_for_bw_calc == 12500);
    CU_ASSERT(timer->expire_time == 5950000);
    timer->timeout_cb(XQC_TIMER_BANDWIDTH_CALCULATE, 5950000, ctl);
    CU_ASSERT(path->path_recv_bandwidth > 0);
    CU_ASSERT(path->path_recv_bandwidth < 400000);

    /* Active paths sum, closed/validating paths do not contribute. */
    xqc_path_ctx_t other = {0};
    other.path_state = XQC_PATH_STATE_ACTIVE;
    other.path_recv_bandwidth_valid = XQC_TRUE;
    other.path_recv_bandwidth = 12345;
    xqc_list_add_tail(&other.path_list, &conn->conn_paths_list);
    CU_ASSERT(xqc_conn_get_received_bandwidth(conn, &bps) == 1);
    CU_ASSERT(bps == path->path_recv_bandwidth + 12345);
    other.path_state = XQC_PATH_STATE_CLOSED;
    CU_ASSERT(xqc_conn_get_received_bandwidth(conn, &bps) == 1);
    CU_ASSERT(bps == path->path_recv_bandwidth);
    xqc_list_del(&other.path_list);

    timer->timeout_cb(XQC_TIMER_BANDWIDTH_CALCULATE, 1, ctl);
    CU_ASSERT(!path->path_recv_bandwidth_valid);
    CU_ASSERT(path->path_recv_unique_for_bw_calc == 0);
    CU_ASSERT(xqc_conn_get_received_bandwidth(conn, &bps) == 0);
    CU_ASSERT(bps == 0);
    xqc_engine_destroy(conn->engine);
}

void
xqc_test_stream_frame()
{
    test_received_bandwidth();
    xqc_int_t ret;

    xqc_connection_t *conn = test_engine_connect();
    CU_ASSERT(conn != NULL);

    xqc_stream_t *stream = xqc_stream_create_with_direction(conn, XQC_STREAM_BIDI, NULL);
    CU_ASSERT(stream != NULL);

    char payload[100];
    xqc_stream_frame_t *frame[10];
    memset(frame, 0, sizeof(frame));

    for (int i = 0; i < 10; i++) {
        frame[i] = xqc_malloc(sizeof(xqc_stream_frame_t));
        memset(frame[i], 0, sizeof(*frame[i]));
        frame[i]->data_length = 10;
        frame[i]->data_offset = i * 10;
        memset(payload + i * 10, i, 10);
        frame[i]->data = xqc_malloc(10);
        memcpy(frame[i]->data, payload + i * 10, 10);
    }

    ret = xqc_insert_stream_frame(conn, stream, frame[1]);
    CU_ASSERT(ret == XQC_OK);
    CU_ASSERT(stream->stream_data_in.merged_offset_end == 0);

    ret = xqc_insert_stream_frame(conn, stream, frame[2]);
    CU_ASSERT(ret == XQC_OK);
    CU_ASSERT(stream->stream_data_in.merged_offset_end == 0);

    ret = xqc_insert_stream_frame(conn, stream, frame[0]);
    CU_ASSERT(ret == XQC_OK);
    CU_ASSERT(stream->stream_data_in.merged_offset_end == 30);

    ret = xqc_insert_stream_frame(conn, stream, frame[3]);
    CU_ASSERT(ret == XQC_OK);
    CU_ASSERT(stream->stream_data_in.merged_offset_end == 40);

    xqc_list_head_t *pos;
    xqc_stream_frame_t *pframe;
    uint64_t offset = 0;
    xqc_list_for_each(pos, &stream->stream_data_in.frames_tailq) {
        pframe = xqc_list_entry(pos, xqc_stream_frame_t, sf_list);
        CU_ASSERT(pframe->data_offset == offset);
        offset += 10;
    }

    char recv_buf[16];
    unsigned recv_buf_size = 16;
    unsigned char fin;
    offset = 0;
    do {
        ret = xqc_stream_recv(stream, recv_buf, recv_buf_size, &fin);
        CU_ASSERT(ret >= 0 || ret == -XQC_EAGAIN);
        if (ret > 0) {
            CU_ASSERT(memcmp(payload + offset, recv_buf, ret) == 0);
        }
        offset += ret;
    } while (ret > 0);

    for (int i = 4; i < 10; i++) {
        xqc_destroy_stream_frame(frame[i]);
    }

    xqc_engine_destroy(conn->engine);
}


/**
 * Test buffered_frame_count limit (CWE-770 mitigation for stream fragmentation attack)
 */
void
xqc_test_stream_frame_buffered_limit()
{
    xqc_int_t ret;

    xqc_connection_t *conn = test_engine_connect();
    CU_ASSERT(conn != NULL);
    if (conn == NULL) return;

    xqc_stream_t *stream = xqc_stream_create_with_direction(conn, XQC_STREAM_BIDI, NULL);
    CU_ASSERT(stream != NULL);
    if (stream == NULL) { xqc_engine_destroy(conn->engine); return; }

    xqc_stream_frame_t *frame1 = xqc_malloc(sizeof(xqc_stream_frame_t));
    memset(frame1, 0, sizeof(*frame1));
    frame1->data_length = 1;
    frame1->data_offset = 99999;  /* out-of-order offset */
    frame1->data = xqc_malloc(1);
    frame1->data[0] = 'A';

    /* Simulate count at limit: should reject */
    stream->stream_data_in.buffered_frame_count = XQC_MAX_STREAM_FRAME_BUFFERED_COUNT;
    ret = xqc_insert_stream_frame(conn, stream, frame1);
    CU_ASSERT(ret == -XQC_ELIMIT);

    /* Simulate count at limit - 1: should accept */
    stream->stream_data_in.buffered_frame_count = XQC_MAX_STREAM_FRAME_BUFFERED_COUNT - 1;
    ret = xqc_insert_stream_frame(conn, stream, frame1);
    CU_ASSERT(ret == XQC_OK);
    CU_ASSERT(stream->stream_data_in.buffered_frame_count == XQC_MAX_STREAM_FRAME_BUFFERED_COUNT);

    /* Next insert should be rejected (count == limit now) */
    xqc_stream_frame_t *frame2 = xqc_malloc(sizeof(xqc_stream_frame_t));
    memset(frame2, 0, sizeof(*frame2));
    frame2->data_length = 1;
    frame2->data_offset = 199999;
    frame2->data = xqc_malloc(1);
    frame2->data[0] = 'B';

    ret = xqc_insert_stream_frame(conn, stream, frame2);
    CU_ASSERT(ret == -XQC_ELIMIT);

    /* cleanup: frame2 was rejected so we free it manually */
    xqc_free(frame2->data);
    xqc_free(frame2);

    xqc_engine_destroy(conn->engine);
}
