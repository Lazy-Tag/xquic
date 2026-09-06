#include <CUnit/CUnit.h>
#include <string.h>
#include <xquic/xquic_typedef.h>
#include "xqc_cid_test.h"
#include "xqc_common_test.h"
#include "src/common/xqc_malloc.h"
#include "src/transport/xqc_recv_timestamps_info.h"
#include "src/transport/xqc_packet_parser.h"
#include "src/transport/xqc_frame_parser.h"
#include "src/transport/xqc_multipath.h"
#include "src/transport/xqc_send_ctl.h"
#include "src/transport/xqc_conn.h"
#include "src/transport/scheduler/xqc_scheduler_ack_v1.h"

#define test_pkt_num 13

void
xqc_test_ack_with_timestamp_normal()
{
    xqc_packet_out_t* packet_out = xqc_packet_out_create(XQC_QUIC_MAX_MSS);
    xqc_connection_t *conn = test_engine_connect();
    xqc_path_ctx_t *path = xqc_calloc(1, sizeof(xqc_path_ctx_t));
    path->path_pn_ctl = xqc_calloc(1, sizeof(xqc_pn_ctl_t));
    // path->path_send_ctl->ctl_largest_recv_time[pns]
    path->path_send_ctl = xqc_calloc(1, sizeof(xqc_send_ctl_t));
    path->path_send_ctl->ctl_largest_recv_time[XQC_PNS_APP_DATA] = 15000;
    xqc_init_list_head(&path->path_pn_ctl->ctl_recv_record[XQC_PNS_APP_DATA].list_head);
    packet_out->po_used_size = 0;
    xqc_recv_timestamps_info_t *recv_timestamp_info = xqc_recv_timestamps_info_create();
    xqc_packet_number_t pkt_num_test_list[test_pkt_num] = {1, 3, 4, 5, 6, 7, 9, 10, 11, 12, 13, 14, 15};
    xqc_usec_t recv_time_test_list[test_pkt_num] = {1000, 3000, 4000, 5000, 6000, 7000, 9000, 10000, 11000, 12000, 13000, 14000, 15000};
    for (int i = 0; i < test_pkt_num; i++) {
        xqc_recv_timestamps_info_add_pkt(recv_timestamp_info, pkt_num_test_list[i], recv_time_test_list[i]);
        xqc_recv_record_add(&path->path_pn_ctl->ctl_recv_record[XQC_PNS_APP_DATA], pkt_num_test_list[i]);
    }
    CU_ASSERT(conn != NULL);
    conn->conn_settings.extended_ack_features = 2;
    conn->conn_settings.max_receive_timestamps_per_ack = 30;
    conn->conn_settings.receive_timestamps_exponent = 0;

    conn->remote_settings.extended_ack_features = 2;
    conn->remote_settings.max_receive_timestamps_per_ack = 30;
    conn->remote_settings.receive_timestamps_exponent = 0;
    conn->local_settings.max_receive_timestamps_per_ack = 30;
    conn->conn_create_time = 0;

    packet_out->po_largest_ack = 15;
    conn->conn_create_time = 0;
    
    path->recv_ts_info = recv_timestamp_info;
    conn->conn_initial_path = path;

    int ret = xqc_write_ack_ext_to_one_packet(conn, packet_out, XQC_PNS_APP_DATA, 1);
    CU_ASSERT(ret == XQC_OK);
    packet_out->po_used_size += ret;

    xqc_packet_in_t* packet_in = xqc_calloc(1, sizeof(xqc_packet_in_t));
    packet_in->buf = packet_out->po_buf;
    packet_in->pos = packet_out->po_buf;
    packet_in->last = packet_out->po_buf + packet_out->po_used_size;
    xqc_ack_timestamp_info_t ack_timestamp;
    ack_timestamp.report_num = 0;
    xqc_ack_info_t ack_info;
    ret = xqc_parse_ack_ext_frame(packet_in, conn, &ack_info, &ack_timestamp);
    CU_ASSERT(ret == XQC_OK);
    CU_ASSERT(ack_timestamp.report_num == test_pkt_num);
    for (int i = 0; i < ack_timestamp.report_num; i++) {
        // printf("pkt_num:%lu, recv_ts:%lu\n", ack_timestamp.pkt_nums[i], ack_timestamp.recv_ts[i]);
        CU_ASSERT(ack_timestamp.recv_ts[i] == recv_time_test_list[test_pkt_num - 1 - i]/1000);
    }
    xqc_engine_destroy(conn->engine);
    xqc_packet_out_destroy(packet_out);
    xqc_recv_timestamps_info_destroy(recv_timestamp_info);
    xqc_free(packet_in);
    xqc_free(path->path_pn_ctl);
    xqc_free(path->path_send_ctl);
    xqc_free(path);
}

void
xqc_test_ack_with_timestamp_no_buf_space()
{
    xqc_packet_out_t* packet_out = xqc_packet_out_create(XQC_QUIC_MAX_MSS);
    xqc_connection_t *conn = test_engine_connect();
    xqc_path_ctx_t *path = xqc_calloc(1, sizeof(xqc_path_ctx_t));
    path->path_pn_ctl = xqc_calloc(1, sizeof(xqc_pn_ctl_t));
    // path->path_send_ctl->ctl_largest_recv_time[pns]
    path->path_send_ctl = xqc_calloc(1, sizeof(xqc_send_ctl_t));
    path->path_send_ctl->ctl_largest_recv_time[XQC_PNS_APP_DATA] = 15000;
    xqc_init_list_head(&path->path_pn_ctl->ctl_recv_record[XQC_PNS_APP_DATA].list_head);
    packet_out->po_used_size = 0;
    xqc_recv_timestamps_info_t *recv_timestamp_info = xqc_recv_timestamps_info_create();
    xqc_packet_number_t pkt_num_test_list[test_pkt_num] = {1, 3, 4, 5, 6, 7, 9, 10, 11, 12, 13, 14, 15};
    xqc_usec_t recv_time_test_list[test_pkt_num] = {1000, 3000, 4000, 5000, 6000, 7000, 9000, 10000, 11000, 12000, 13000, 14000, 15000};
    for (int i = 0; i < test_pkt_num; i++) {
        xqc_recv_timestamps_info_add_pkt(recv_timestamp_info, pkt_num_test_list[i], recv_time_test_list[i]);
        xqc_recv_record_add(&path->path_pn_ctl->ctl_recv_record[XQC_PNS_APP_DATA], pkt_num_test_list[i]);
    }
    CU_ASSERT(conn != NULL);
    conn->conn_settings.extended_ack_features = 2;
    conn->conn_settings.max_receive_timestamps_per_ack = 30;
    conn->conn_settings.receive_timestamps_exponent = 0;

    conn->remote_settings.extended_ack_features = 2;
    conn->remote_settings.max_receive_timestamps_per_ack = 30;
    conn->remote_settings.receive_timestamps_exponent = 0;
    conn->local_settings.max_receive_timestamps_per_ack = 30;
    conn->conn_create_time = 0;

    packet_out->po_largest_ack = 15;
    conn->conn_create_time = 0;
    
    path->recv_ts_info = recv_timestamp_info;
    conn->conn_initial_path = path;
    packet_out->po_used_size = 1400;

    ssize_t ret;
    int has_gap;
    xqc_packet_number_t largest_ack;
    xqc_usec_t now = xqc_monotonic_timestamp();

    xqc_pn_ctl_t *pn_ctl = xqc_get_pn_ctl(conn, path);

    ret = xqc_gen_ack_ext_frame(conn, packet_out, now, conn->local_settings.ack_delay_exponent,
                            &pn_ctl->ctl_recv_record[XQC_PNS_APP_DATA], path->path_send_ctl->ctl_largest_recv_time[XQC_PNS_APP_DATA],
                            &has_gap, &largest_ack, path->recv_ts_info);

    CU_ASSERT(ret == -XQC_ENOBUF);
    xqc_engine_destroy(conn->engine);
    xqc_packet_out_destroy(packet_out);
    xqc_recv_timestamps_info_destroy(recv_timestamp_info);
    xqc_free(path->path_pn_ctl);
    xqc_free(path->path_send_ctl);
    xqc_free(path);
}


void
xqc_test_ack_with_timestamp_partial_writing()
{
    xqc_packet_out_t* packet_out = xqc_packet_out_create(XQC_QUIC_MAX_MSS);
    xqc_connection_t *conn = test_engine_connect();
    xqc_path_ctx_t *path = xqc_calloc(1, sizeof(xqc_path_ctx_t));
    path->path_pn_ctl = xqc_calloc(1, sizeof(xqc_pn_ctl_t));
    // path->path_send_ctl->ctl_largest_recv_time[pns]
    path->path_send_ctl = xqc_calloc(1, sizeof(xqc_send_ctl_t));
    path->path_send_ctl->ctl_largest_recv_time[XQC_PNS_APP_DATA] = 15000;
    xqc_init_list_head(&path->path_pn_ctl->ctl_recv_record[XQC_PNS_APP_DATA].list_head);
    packet_out->po_used_size = 0;
    xqc_recv_timestamps_info_t *recv_timestamp_info = xqc_recv_timestamps_info_create();
    xqc_packet_number_t pkt_num_test_list[test_pkt_num] = {1, 3, 4, 5, 6, 7, 9, 10, 11, 12, 13, 14, 15};
    xqc_usec_t recv_time_test_list[test_pkt_num] = {1000, 3000, 4000, 5000, 6000, 7000, 9000, 10000, 11000, 12000, 13000, 14000, 15000};
    for (int i = 0; i < test_pkt_num; i++) {
        xqc_recv_timestamps_info_add_pkt(recv_timestamp_info, pkt_num_test_list[i], recv_time_test_list[i]);
        xqc_recv_record_add(&path->path_pn_ctl->ctl_recv_record[XQC_PNS_APP_DATA], pkt_num_test_list[i]);
    }
    CU_ASSERT(conn != NULL);
    conn->conn_settings.extended_ack_features = 2;
    conn->conn_settings.max_receive_timestamps_per_ack = 30;
    conn->conn_settings.receive_timestamps_exponent = 0;

    conn->remote_settings.extended_ack_features = 2;
    conn->remote_settings.max_receive_timestamps_per_ack = 30;
    conn->remote_settings.receive_timestamps_exponent = 0;
    conn->local_settings.max_receive_timestamps_per_ack = 30;
    conn->conn_create_time = 0;

    packet_out->po_largest_ack = 15;
    conn->conn_create_time = 0;
    
    path->recv_ts_info = recv_timestamp_info;
    conn->conn_initial_path = path;
    int used_size = 1398;
    packet_out->po_used_size = used_size;

    int ret;
    int has_gap;
    xqc_packet_number_t largest_ack;
    xqc_usec_t now = xqc_monotonic_timestamp();

    xqc_pn_ctl_t *pn_ctl = xqc_get_pn_ctl(conn, path);

    ret = xqc_write_ack_ext_to_one_packet(conn, packet_out, XQC_PNS_APP_DATA, 1);
    CU_ASSERT(ret == XQC_OK);
    CU_ASSERT(recv_timestamp_info->nobuf_for_ts_in_last_ext_ack == 1);
    packet_out->po_used_size += ret;

    xqc_packet_in_t* packet_in = xqc_calloc(1, sizeof(xqc_packet_in_t));
    packet_in->buf = packet_out->po_buf;
    packet_in->pos = packet_out->po_buf + used_size;
    packet_in->last = packet_out->po_buf + packet_out->po_used_size;
    xqc_ack_timestamp_info_t ack_timestamp;
    ack_timestamp.report_num = 0;
    xqc_ack_info_t ack_info;
    ret = xqc_parse_ack_ext_frame(packet_in, conn, &ack_info, &ack_timestamp);
    CU_ASSERT(ack_info.n_ranges == 3);
    CU_ASSERT(ret == XQC_OK);
    CU_ASSERT(ack_timestamp.report_num == 0);
    xqc_engine_destroy(conn->engine);
    xqc_packet_out_destroy(packet_out);
    xqc_recv_timestamps_info_destroy(recv_timestamp_info);
    xqc_free(packet_in);
    xqc_free(path->path_pn_ctl);
    xqc_free(path->path_send_ctl);
    xqc_free(path);
}

void
xqc_test_peer_delivery_rate()
{
    xqc_connection_t conn;
    xqc_send_ctl_t send_ctl;
    memset(&conn, 0, sizeof(conn));
    memset(&send_ctl, 0, sizeof(send_ctl));
    send_ctl.ctl_conn = &conn;
    send_ctl.ctl_srtt = 80000;

    conn.conn_type = XQC_CONN_TYPE_CLIENT;
    send_ctl.ctl_delivered = 1000;
    xqc_send_ctl_on_peer_ack_delivery_sample(
        &send_ctl, 100000, 1000000);
    CU_ASSERT(send_ctl.ctl_peer_delivery_sampling == 0);
    CU_ASSERT(xqc_send_ctl_get_peer_delivery_rate(
        &send_ctl, 1000000) == 0);

    conn.conn_type = XQC_CONN_TYPE_SERVER;

    xqc_send_ctl_on_peer_ack_delivery_sample(
        &send_ctl, 100000, 1000000);
    send_ctl.ctl_delivered = 2000;
    xqc_send_ctl_on_peer_ack_delivery_sample(
        &send_ctl, 110000, 1010000);
    CU_ASSERT(xqc_send_ctl_get_peer_delivery_rate(
        &send_ctl, 1010000) == 0);

    send_ctl.ctl_delivered = 5000;
    xqc_send_ctl_on_peer_ack_delivery_sample(
        &send_ctl, 140000, 1040000);
    CU_ASSERT(xqc_send_ctl_get_peer_delivery_rate(
        &send_ctl, 1040000) == 100000);

    send_ctl.ctl_delivered = 7000;
    xqc_send_ctl_on_peer_ack_delivery_sample(
        &send_ctl, 180000, 1080000);
    CU_ASSERT(xqc_send_ctl_get_peer_delivery_rate(
        &send_ctl, 1080000) == 75000);

    send_ctl.ctl_delivered = 15000;
    xqc_send_ctl_on_peer_ack_delivery_sample(
        &send_ctl, 220000, 1120000);
    CU_ASSERT(xqc_send_ctl_get_peer_delivery_rate(
        &send_ctl, 1120000) == 90625);
    CU_ASSERT(xqc_send_ctl_get_peer_delivery_rate(
        &send_ctl, 1620001) == 0);

    send_ctl.ctl_delivered = 16000;
    xqc_send_ctl_on_peer_ack_delivery_sample(
        &send_ctl, 210000, 1140000);
    CU_ASSERT(send_ctl.ctl_peer_delivered == 15000);
    CU_ASSERT(send_ctl.ctl_peer_ack_timestamp == 220000);

    send_ctl.ctl_app_limited = 1;
    xqc_send_ctl_on_peer_ack_delivery_sample(
        &send_ctl, 260000, 1160000);
    send_ctl.ctl_app_limited = 0;
    send_ctl.ctl_delivered = 17000;
    xqc_send_ctl_on_peer_ack_delivery_sample(
        &send_ctl, 300000, 1200000);
    CU_ASSERT(send_ctl.ctl_peer_delivery_rate == 90625);
    send_ctl.ctl_delivered = 21000;
    xqc_send_ctl_on_peer_ack_delivery_sample(
        &send_ctl, 340000, 1240000);
    CU_ASSERT(send_ctl.ctl_peer_delivery_rate > 90625);
}

void
xqc_test_peer_data_owd()
{
    xqc_connection_t conn;
    xqc_send_ctl_t send_ctl;
    memset(&conn, 0, sizeof(conn));
    memset(&send_ctl, 0, sizeof(send_ctl));
    send_ctl.ctl_conn = &conn;
    send_ctl.ctl_srtt = 100000;
    send_ctl.ctl_minrtt = 80000;

    xqc_owd_t data_owd = 0;
    conn.conn_type = XQC_CONN_TYPE_CLIENT;
    xqc_send_ctl_on_peer_data_owd_sample(
        &send_ctl, 1100000, 1000000, 10000, 1200000);
    CU_ASSERT(send_ctl.ctl_peer_data_owd_sample_count == 0);

    conn.conn_type = XQC_CONN_TYPE_SERVER;
    xqc_send_ctl_on_peer_data_owd_sample(
        &send_ctl, 1100000, 1000000, 10000, 1200000);
    CU_ASSERT(send_ctl.ctl_peer_data_owd_sample_count == 1);
    CU_ASSERT(xqc_send_ctl_get_peer_data_owd(
        &send_ctl, 1200000, &data_owd) == XQC_TRUE);
    CU_ASSERT(data_owd == 40000);

    xqc_send_ctl_on_peer_data_owd_sample(
        &send_ctl, 1230000, 1100000, 10000, 1300000);
    CU_ASSERT(xqc_send_ctl_get_peer_data_owd(
        &send_ctl, 1300000, &data_owd) == XQC_TRUE);
    CU_ASSERT(data_owd == 55000);
    CU_ASSERT(xqc_send_ctl_get_peer_data_owd(
        &send_ctl, 1800001, &data_owd) == XQC_FALSE);

    memset(&send_ctl, 0, sizeof(send_ctl));
    send_ctl.ctl_conn = &conn;
    send_ctl.ctl_srtt = 100000;
    send_ctl.ctl_minrtt = 80000;
    xqc_send_ctl_on_peer_data_owd_sample(
        &send_ctl, 1600000, 1000000, 10000, 1200000);
    CU_ASSERT(xqc_send_ctl_get_peer_data_owd(
        &send_ctl, 1200000, &data_owd) == XQC_TRUE);
    CU_ASSERT(data_owd == 40000);

    xqc_send_ctl_t reference_ctl, queued_ctl;
    xqc_path_ctx_t reference_path, queued_path;
    memset(&reference_ctl, 0, sizeof(reference_ctl));
    memset(&queued_ctl, 0, sizeof(queued_ctl));
    memset(&reference_path, 0, sizeof(reference_path));
    memset(&queued_path, 0, sizeof(queued_path));
    xqc_init_list_head(&conn.conn_paths_list);
    xqc_init_list_head(&reference_path.path_list);
    xqc_init_list_head(&queued_path.path_list);
    reference_path.path_send_ctl = &reference_ctl;
    queued_path.path_send_ctl = &queued_ctl;
    reference_ctl.ctl_conn = &conn;
    queued_ctl.ctl_conn = &conn;
    reference_ctl.ctl_minrtt = 80000;
    reference_ctl.ctl_peer_data_owd = 90000;
    reference_ctl.ctl_peer_min_data_owd = 90000;
    reference_ctl.ctl_peer_data_owd_update_time = 1200000;
    reference_ctl.ctl_peer_data_owd_sample_count = 1;
    queued_ctl.ctl_minrtt = 450000;
    queued_ctl.ctl_peer_data_owd = 100000;
    queued_ctl.ctl_peer_min_data_owd = 20000;
    queued_ctl.ctl_peer_data_owd_update_time = 1200000;
    queued_ctl.ctl_peer_data_owd_sample_count = 2;
    xqc_list_add_tail(&reference_path.path_list, &conn.conn_paths_list);
    xqc_list_add_tail(&queued_path.path_list, &conn.conn_paths_list);

    CU_ASSERT(xqc_send_ctl_get_peer_data_owd(
        &queued_ctl, 1200000, &data_owd) == XQC_TRUE);
    CU_ASSERT(data_owd == 50000);
}

void
xqc_test_ack_path_measurement()
{
    xqc_send_ctl_t send_ctl;
    memset(&send_ctl, 0, sizeof(send_ctl));
    send_ctl.ctl_srtt = 250000;
    send_ctl.ctl_rttvar = 125000;
    send_ctl.ctl_minrtt = 200000;
    send_ctl.ctl_latest_rtt = 240000;
    xqc_queue_init(&send_ctl.ctl_ack_time_q);

    CU_ASSERT(xqc_send_ctl_update_ack_path_measurement(
        &send_ctl, 100000, 60000, 1000000) == XQC_TRUE);
    CU_ASSERT_EQUAL(250000, send_ctl.ctl_srtt);
    CU_ASSERT_EQUAL(125000, send_ctl.ctl_rttvar);
    CU_ASSERT_EQUAL(200000, send_ctl.ctl_minrtt);
    CU_ASSERT_EQUAL(240000, send_ctl.ctl_latest_rtt);
    CU_ASSERT_EQUAL(100000, send_ctl.ctl_ack_path_measurement.srtt);
    CU_ASSERT_EQUAL(50000, send_ctl.ctl_ack_path_measurement.rttvar);
    CU_ASSERT_EQUAL(10000, send_ctl.ctl_ack_path_measurement.clock_offset);

    xqc_owd_t ack_owd = 0;
    CU_ASSERT(xqc_ack_v1_get_ack_owd_at(
        &send_ctl, 1050000, &ack_owd) == XQC_TRUE);
    CU_ASSERT_EQUAL(50000, ack_owd);
    CU_ASSERT(xqc_ack_v1_get_ack_owd_at(
        &send_ctl, 1300001, &ack_owd) == XQC_FALSE);
    CU_ASSERT(xqc_ack_v1_get_candidate_ack_owd(
        &send_ctl, 1300001, XQC_FALSE, &ack_owd) == XQC_FALSE);
    CU_ASSERT(xqc_ack_v1_get_candidate_ack_owd(
        &send_ctl, 1300001, XQC_TRUE, &ack_owd) == XQC_TRUE);
    CU_ASSERT_EQUAL(50000, ack_owd);

    for (xqc_packet_number_t pkt_num = 0;
         pkt_num <= XQC_ACK_TIMESTAMP_QUEUE_MAX; pkt_num++)
    {
        CU_ASSERT_EQUAL(XQC_OK, xqc_send_ctl_add_ack_timestamp(
            &send_ctl, XQC_PNS_APP_DATA, pkt_num, 2000000 + pkt_num));
    }
    CU_ASSERT_EQUAL(XQC_ACK_TIMESTAMP_QUEUE_MAX,
                    send_ctl.ctl_ack_time_q_count);

    xqc_usec_t timestamp = 0;
    CU_ASSERT(xqc_send_ctl_take_ack_timestamp(
        &send_ctl, 0, 2100000, &timestamp) == XQC_FALSE);
    CU_ASSERT(xqc_send_ctl_take_ack_timestamp(
        &send_ctl, 1, 2100000, &timestamp) == XQC_TRUE);
    CU_ASSERT_EQUAL(2000001, timestamp);
    CU_ASSERT(xqc_send_ctl_take_ack_timestamp(
        &send_ctl, XQC_MAX_UINT64_VALUE, 2100000,
        &timestamp) == XQC_FALSE);
    CU_ASSERT_EQUAL(0, send_ctl.ctl_ack_time_q_count);
}


void
xqc_test_ack_with_timestamp()
{
    xqc_test_ack_with_timestamp_normal();
    xqc_test_ack_with_timestamp_no_buf_space();
    xqc_test_ack_with_timestamp_partial_writing();
    xqc_test_peer_delivery_rate();
}
