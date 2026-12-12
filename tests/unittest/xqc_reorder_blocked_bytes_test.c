#include "src/transport/xqc_conn.h"
#include "src/transport/xqc_stream.h"
#include <stdio.h>
#include <stdlib.h>

#define CHECK(e) do { if (!(e)) { fprintf(stderr, "line %d: %s\n", __LINE__, #e); exit(1); } } while (0)

int main(void)
{
    xqc_connection_t conn = {0};
    xqc_stream_t streams[2] = {0};
    xqc_stream_frame_t frames[6] = {0};
    xqc_init_list_head(&conn.conn_all_streams);
    CHECK(xqc_conn_get_reorder_blocked_bytes(NULL) == 0);
    CHECK(xqc_conn_get_reorder_blocked_bytes(&conn) == 0);
    for (int i = 0; i < 2; ++i) {
        xqc_init_list_head(&streams[i].stream_data_in.frames_tailq);
        xqc_list_add_tail(&streams[i].all_stream_list, &conn.conn_all_streams);
    }
    /* Readable prefix, duplicate and overlapping out-of-order ranges,
     * then another island. Count actual bytes, not the missing gaps. */
    uint64_t offsets[] = {0, 200, 200, 250, 500, 100};
    unsigned lengths[] = {100, 100, 100, 150, 20, 50};
    for (int i = 0; i < 6; ++i) {
        frames[i].data_offset = offsets[i];
        frames[i].data_length = lengths[i];
        xqc_list_add_tail(&frames[i].sf_list,
            &streams[i == 5].stream_data_in.frames_tailq);
    }
    streams[0].stream_data_in.merged_offset_end = 100;
    CHECK(xqc_conn_get_reorder_blocked_bytes(&conn) == 270);
    /* Filling the first gap makes the whole first island readable. */
    streams[0].stream_data_in.merged_offset_end = 400;
    CHECK(xqc_conn_get_reorder_blocked_bytes(&conn) == 70);
    streams[1].stream_state_recv = XQC_RECV_STREAM_ST_RESET_RECVD;
    CHECK(xqc_conn_get_reorder_blocked_bytes(&conn) == 20);
    streams[0].stream_data_in.merged_offset_end = 520;
    CHECK(xqc_conn_get_reorder_blocked_bytes(&conn) == 0);
    puts("reorder blocked bytes: passed");
    return 0;
}
