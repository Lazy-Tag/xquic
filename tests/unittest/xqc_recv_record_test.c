/**
 * @copyright Copyright (c) 2022, Alibaba Group Holding Limited
 */

#include "xqc_recv_record_test.h"
#include "src/transport/xqc_packet.h"
#include "src/transport/xqc_packet_out.h"
#include "src/transport/xqc_recv_record.h"
#include <string.h>
#include <CUnit/CUnit.h>
#include <stdio.h>

void
xqc_test_recv_record()
{
    xqc_list_head_t *pos;
    xqc_pktno_range_node_t *pnode;
    xqc_recv_record_t record;
    memset(&record, 0, sizeof(xqc_recv_record_t));
    xqc_init_list_head(&record.list_head);

    xqc_recv_record_add(&record, 0);
    xqc_recv_record_add(&record, 1);
    xqc_recv_record_add(&record, 10);
    xqc_recv_record_add(&record, 2);

    xqc_list_for_each(pos, &record.list_head) {
        pnode = xqc_list_entry(pos, xqc_pktno_range_node_t, list);
        //printf("low:%llu, high=%llu\n", pnode->pktno_range.low, pnode->pktno_range.high);
    }

    /* printf("largest=%llu\n", xqc_recv_record_largest(&record)); */
    CU_ASSERT(10 == xqc_recv_record_largest(&record));


    xqc_recv_record_del(&record, 5);
    xqc_list_for_each(pos, &record.list_head) {
        pnode = xqc_list_entry(pos, xqc_pktno_range_node_t, list);
        //printf("low:%llu, high=%llu\n", pnode->pktno_range.low, pnode->pktno_range.high);
    }

    xqc_recv_record_destroy(&record);

    xqc_ack_sent_record_t ack_sent_record;
    CU_ASSERT_EQUAL(XQC_OK, xqc_ack_sent_record_init(&ack_sent_record));

    xqc_packet_out_t packet_out;
    memset(&packet_out, 0, sizeof(packet_out));
    packet_out.po_pkt.pkt_num = 100;
    packet_out.po_largest_ack = 10;
    packet_out.po_path_to_be_ack = 0;
    CU_ASSERT_EQUAL(XQC_OK, xqc_ack_sent_record_add(
        &ack_sent_record, &packet_out, 0, 1000));

    packet_out.po_pkt.pkt_num = 101;
    packet_out.po_largest_ack = 20;
    packet_out.po_path_to_be_ack = 1;
    CU_ASSERT_EQUAL(XQC_OK, xqc_ack_sent_record_add(
        &ack_sent_record, &packet_out, 0, 1001));

    packet_out.po_pkt.pkt_num = 102;
    packet_out.po_largest_ack = 30;
    packet_out.po_path_to_be_ack = 2;
    CU_ASSERT_EQUAL(XQC_OK, xqc_ack_sent_record_add(
        &ack_sent_record, &packet_out, 0, 1002));

    /* A second ACK for the same origin path is throttled within one RTT. */
    packet_out.po_pkt.pkt_num = 103;
    packet_out.po_largest_ack = 40;
    packet_out.po_path_to_be_ack = 1;
    CU_ASSERT_EQUAL(XQC_OK, xqc_ack_sent_record_add(
        &ack_sent_record, &packet_out, 100, 1050));

    xqc_ack_info_t ack_info;
    memset(&ack_info, 0, sizeof(ack_info));
    ack_info.n_ranges = 2;
    ack_info.ranges[0].low = 102;
    ack_info.ranges[0].high = 102;
    ack_info.ranges[1].low = 100;
    ack_info.ranges[1].high = 100;

    xqc_ack_sent_entry_t acked_entries[XQC_ACK_SENT_RECORD_CAPACITY];
    size_t acked_count = xqc_ack_sent_record_on_ack(
        &ack_sent_record, &ack_info, acked_entries,
        XQC_ACK_SENT_RECORD_CAPACITY);
    CU_ASSERT_EQUAL(2, acked_count);
    CU_ASSERT_EQUAL(102, acked_entries[0].pkt_num);
    CU_ASSERT_EQUAL(30, acked_entries[0].largest_ack);
    CU_ASSERT_EQUAL(2, acked_entries[0].path_id);
    CU_ASSERT_EQUAL(100, acked_entries[1].pkt_num);
    CU_ASSERT_EQUAL(10, acked_entries[1].largest_ack);
    CU_ASSERT_EQUAL(0, acked_entries[1].path_id);

    memset(&ack_info, 0, sizeof(ack_info));
    ack_info.n_ranges = 1;
    ack_info.ranges[0].low = 101;
    ack_info.ranges[0].high = 101;
    acked_count = xqc_ack_sent_record_on_ack(
        &ack_sent_record, &ack_info, acked_entries,
        XQC_ACK_SENT_RECORD_CAPACITY);
    CU_ASSERT_EQUAL(1, acked_count);
    CU_ASSERT_EQUAL(101, acked_entries[0].pkt_num);
    CU_ASSERT_EQUAL(20, acked_entries[0].largest_ack);
    CU_ASSERT_EQUAL(1, acked_entries[0].path_id);

    xqc_ack_sent_record_destroy(&ack_sent_record);
}
