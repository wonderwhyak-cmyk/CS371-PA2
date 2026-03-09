/*
# Copyright 2025 University of Kentucky
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# SPDX-License-Identifier: Apache-2.0
*/

/* 
Please specify the group members here

# Student #1: Awashyek K
# Student #2: N/A
# Student #3: N?A

*/

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <pthread.h>

#include <errno.h>
#include <fcntl.h>
#include <stdint.h>

#define MAX_EVENTS 64
#define MESSAGE_SIZE 16
#define DEFAULT_CLIENT_THREADS 4
#define WINDOW_SIZE 32
#define INITIAL_TIMEOUT_MS 100

char *server_ip = "127.0.0.1";
int server_port = 12345;
int num_client_threads = DEFAULT_CLIENT_THREADS;
int num_requests = 1000000;

/*
 * PA2 update:
 * Task 1 uses UDP and pipelining, so each datagram carries a sequence number.
 * This allows the client to identify which returned datagram has arrived.
 */
typedef struct {
    uint32_t seq_num;
    char payload[MESSAGE_SIZE - sizeof(uint32_t)];
} packet_t;

/*
 * This structure is used to store per-thread data in the client
 */
typedef struct {
    int epoll_fd;        /* File descriptor for the epoll instance, used for monitoring events on the socket. */
    int socket_fd;       /* File descriptor for the client socket connected to the server. */
    long long total_rtt; /* Accumulated Round-Trip Time (RTT) for all messages sent and received (in microseconds). */
    long total_messages; /* Total number of messages sent and received. */
    float request_rate;  /* Computed request rate (requests per second) based on RTT and total messages. */
} client_thread_data_t;

/*
 * PA2 update:
 * Small helper functions added to preserve the original skeleton structure
 * while supporting UDP + epoll cleanly.
 */
static void die(const char *msg) {
    perror(msg);
    exit(EXIT_FAILURE);
}

static int set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) return -1;
    if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) return -1;
    return 0;
}

static long long time_diff_us(const struct timeval *start, const struct timeval *end) {
    long long s = (long long)start->tv_sec * 1000000LL + (long long)start->tv_usec;
    long long e = (long long)end->tv_sec * 1000000LL + (long long)end->tv_usec;
    return e - s;
}

/*
 * This function runs in a separate client thread to handle communication with the server
 */
void *client_thread_func(void *arg) {
    client_thread_data_t *data = (client_thread_data_t *)arg;
    struct epoll_event event, events[MAX_EVENTS];
    char send_buf[MESSAGE_SIZE] = "ABCDEFGHIJKMLNOP"; /* Send 16-Bytes message every time */
    char recv_buf[MESSAGE_SIZE];
    struct timeval start, end;

    // Hint 1: register the "connected" client_thread's socket in the its epoll instance
    // Hint 2: use gettimeofday() and "struct timeval start, end" to record timestamp, which can be used to calculated RTT.

    /* TODO:
     * It sends messages to the server, waits for a response using epoll,
     * and measures the round-trip time (RTT) of this request-response.
     */
    /* PA2 update:
     * For Task 1, this block becomes a UDP pipelined sender/receiver.
     * The thread sends multiple outstanding datagrams up to WINDOW_SIZE,
     * then uses epoll to receive echoed datagrams and timeout logic to
     * detect loss. No retransmission is performed in Task 1.
     */
    memset(&event, 0, sizeof(event));
    event.events = EPOLLIN;
    event.data.fd = data->socket_fd;

    if (epoll_ctl(data->epoll_fd, EPOLL_CTL_ADD, data->socket_fd, &event) < 0) {
        die("client epoll_ctl(ADD)");
    }

    struct sockaddr_in server_addr;
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons((uint16_t)server_port);
    if (inet_pton(AF_INET, server_ip, &server_addr.sin_addr) != 1) {
        fprintf(stderr, "Invalid server IP: %s\n", server_ip);
        exit(EXIT_FAILURE);
    }

    packet_t *packets = (packet_t *)calloc((size_t)num_requests, sizeof(packet_t));
    struct timeval *send_times = (struct timeval *)calloc((size_t)num_requests, sizeof(struct timeval));
    int *state = (int *)calloc((size_t)num_requests, sizeof(int));
    /*
     * state meaning:
     * 0 = not sent
     * 1 = in flight
     * 2 = received
     * 3 = timed out / lost
     */
    if (!packets || !send_times || !state) {
        die("calloc");
    }

    data->total_rtt = 0;
    data->total_messages = 0;
    data->request_rate = 0.0f;

    long tx_count = 0;
    long rx_count = 0;
    int next_seq = 0;
    int completed = 0;
    int in_flight = 0;

    while (completed < num_requests) {
        while (in_flight < WINDOW_SIZE && next_seq < num_requests) {
            packets[next_seq].seq_num = htonl((uint32_t)next_seq);
            memcpy(packets[next_seq].payload, send_buf, sizeof(packets[next_seq].payload));

            if (gettimeofday(&start, NULL) < 0) die("gettimeofday(start)");
            send_times[next_seq] = start;

            ssize_t sent = sendto(data->socket_fd,
                                  &packets[next_seq],
                                  sizeof(packet_t),
                                  0,
                                  (struct sockaddr *)&server_addr,
                                  sizeof(server_addr));
            if (sent != (ssize_t)sizeof(packet_t)) {
                die("client sendto");
            }

            state[next_seq] = 1;
            tx_count++;
            in_flight++;
            next_seq++;
        }

        int nfds = epoll_wait(data->epoll_fd, events, MAX_EVENTS, INITIAL_TIMEOUT_MS);
        if (nfds < 0) {
            if (errno == EINTR) continue;
            die("client epoll_wait");
        }

        if (nfds > 0) {
            for (int e = 0; e < nfds; e++) {
                if (events[e].data.fd == data->socket_fd && (events[e].events & EPOLLIN)) {
                    while (1) {
                        struct sockaddr_in from_addr;
                        socklen_t from_len = sizeof(from_addr);
                        packet_t recv_pkt;

                        ssize_t n = recvfrom(data->socket_fd,
                                             &recv_pkt,
                                             sizeof(recv_pkt),
                                             0,
                                             (struct sockaddr *)&from_addr,
                                             &from_len);
                        if (n < 0) {
                            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                            if (errno == EINTR) continue;
                            die("client recvfrom");
                        }

                        if (n != (ssize_t)sizeof(packet_t)) {
                            continue;
                        }

                        uint32_t seq = ntohl(recv_pkt.seq_num);
                        if (seq < (uint32_t)num_requests && state[seq] == 1) {
                            if (gettimeofday(&end, NULL) < 0) die("gettimeofday(end)");
                            data->total_rtt += time_diff_us(&send_times[seq], &end);
                            data->total_messages++;
                            rx_count++;
                            state[seq] = 2;
                            in_flight--;
                            completed++;
                        }
                    }
                }
            }
        }

        if (gettimeofday(&end, NULL) < 0) die("gettimeofday(timeout_check)");
        for (int i = 0; i < next_seq; i++) {
            if (state[i] == 1) {
                long long elapsed = time_diff_us(&send_times[i], &end);
                if (elapsed >= (long long)INITIAL_TIMEOUT_MS * 1000LL) {
                    state[i] = 3;
                    in_flight--;
                    completed++;
                }
            }
        }
    }

    /* TODO:
     * The function exits after sending and receiving a predefined number of messages (num_requests). 
     * It calculates the request rate based on total messages and RTT
     */
    /* PA2 update:
     * Task 1 measures packet loss using:
     *   lost_pkt_cnt = tx_cnt - rx_cnt
     * To stay close to the PA1 skeleton, total_messages stores successful
     * returns and request_rate is computed from successful RTT samples.
     */
    long lost_pkt_cnt = tx_count - rx_count;
    (void)lost_pkt_cnt; /* preserved for correctness even if only aggregated later */

    if (data->total_rtt > 0) {
        double total_seconds = (double)data->total_rtt / 1000000.0;
        data->request_rate = (float)((double)data->total_messages / total_seconds);
    } else {
        data->request_rate = 0.0f;
    }

    free(packets);
    free(send_times);
    free(state);

    return NULL;
}

/*
 * This function orchestrates multiple client threads to send requests to a server,
 * collect performance data of each threads, and compute aggregated metrics of all threads.
 */
void run_client() {
    pthread_t threads[num_client_threads];
    client_thread_data_t thread_data[num_client_threads];
    struct sockaddr_in server_addr;

    /* TODO:
     * Create sockets and epoll instances for client threads
     * and connect these sockets of client threads to the server
     */
    /* PA2 update:
     * UDP is connectionless, so unlike PA1 there is no TCP connect() step.
     * Each thread simply creates a UDP socket and an epoll instance.
     */
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons((uint16_t)server_port);
    if (inet_pton(AF_INET, server_ip, &server_addr.sin_addr) != 1) {
        fprintf(stderr, "Invalid server IP: %s\n", server_ip);
        exit(EXIT_FAILURE);
    }

    for (int i = 0; i < num_client_threads; i++) {
        thread_data[i].socket_fd = socket(AF_INET, SOCK_DGRAM, 0);
        if (thread_data[i].socket_fd < 0) die("client socket");

        if (set_nonblocking(thread_data[i].socket_fd) < 0) {
            die("client set_nonblocking");
        }

        thread_data[i].epoll_fd = epoll_create1(0);
        if (thread_data[i].epoll_fd < 0) die("client epoll_create1");

        thread_data[i].total_rtt = 0;
        thread_data[i].total_messages = 0;
        thread_data[i].request_rate = 0.0f;
    }
    
    // Hint: use thread_data to save the created socket and epoll instance for each thread
    // You will pass the thread_data to pthread_create() as below
    for (int i = 0; i < num_client_threads; i++) {
        pthread_create(&threads[i], NULL, client_thread_func, &thread_data[i]);
    }

    /* TODO:
     * Wait for client threads to complete and aggregate metrics of all client threads
     */
    /* PA2 update:
     * Aggregate successful RTT and throughput exactly as in PA1 style.
     * Since Task 1 also requires observable packet loss, loss is inferred as:
     *   total_tx_count - total_messages
     * Here, each thread sends num_requests original packets.
     */
    long long total_rtt = 0;
    long total_messages = 0;
    float total_request_rate = 0.0f;
    long total_tx_count = 0;

    for (int i = 0; i < num_client_threads; i++) {
        pthread_join(threads[i], NULL);

        total_rtt += thread_data[i].total_rtt;
        total_messages += thread_data[i].total_messages;
        total_request_rate += thread_data[i].request_rate;
        total_tx_count += num_requests;

        close(thread_data[i].socket_fd);
        close(thread_data[i].epoll_fd);
    }

    long total_lost = total_tx_count - total_messages;

    if (total_messages > 0) {
        printf("Average RTT: %lld us\n", total_rtt / total_messages);
    } else {
        printf("Average RTT: 0 us\n");
    }
    printf("Total Successful Responses: %ld\n", total_messages);
    printf("Total Lost Packets: %ld\n", total_lost);
    printf("Total Request Rate: %f messages/s\n", total_request_rate);
}

void run_server() {

    /* TODO:
     * Server creates listening socket and epoll instance.
     * Server registers the listening socket to epoll
     */
    /* PA2 update:
     * In UDP there is no listening socket and no accept().
     * The server creates one UDP socket, binds it, makes it non-blocking,
     * and registers it with epoll for readable datagrams.
     */
    int server_fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (server_fd < 0) die("server socket");

    int opt = 1;
    if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        die("server setsockopt");
    }

    if (set_nonblocking(server_fd) < 0) {
        die("server set_nonblocking");
    }

    struct sockaddr_in server_addr;
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = htonl(INADDR_ANY);
    server_addr.sin_port = htons((uint16_t)server_port);

    if (bind(server_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
        die("server bind");
    }

    int epoll_fd = epoll_create1(0);
    if (epoll_fd < 0) die("server epoll_create1");

    struct epoll_event event;
    memset(&event, 0, sizeof(event));
    event.events = EPOLLIN;
    event.data.fd = server_fd;

    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, server_fd, &event) < 0) {
        die("server epoll_ctl(ADD)");
    }

    /* Server's run-to-completion event loop */
    while (1) {
        /* TODO:
         * Server uses epoll to handle connection establishment with clients
         * or receive the message from clients and echo the message back
         */
        /* PA2 update:
         * UDP is connectionless, so this loop only needs to receive datagrams
         * and echo them back to the sender address using recvfrom()/sendto().
         */
        struct epoll_event events[MAX_EVENTS];
        int nfds = epoll_wait(epoll_fd, events, MAX_EVENTS, -1);
        if (nfds < 0) {
            if (errno == EINTR) continue;
            die("server epoll_wait");
        }

        for (int i = 0; i < nfds; i++) {
            if (events[i].data.fd != server_fd) continue;

            while (1) {
                struct sockaddr_in client_addr;
                socklen_t client_len = sizeof(client_addr);
                packet_t pkt;

                ssize_t n = recvfrom(server_fd,
                                     &pkt,
                                     sizeof(pkt),
                                     0,
                                     (struct sockaddr *)&client_addr,
                                     &client_len);
                if (n < 0) {
                    if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                    if (errno == EINTR) continue;
                    die("server recvfrom");
                }

                if (n != (ssize_t)sizeof(packet_t)) {
                    continue;
                }

                ssize_t sent = sendto(server_fd,
                                      &pkt,
                                      sizeof(pkt),
                                      0,
                                      (struct sockaddr *)&client_addr,
                                      client_len);
                if (sent != (ssize_t)sizeof(packet_t)) {
                    die("server sendto");
                }
            }
        }
    }
}

int main(int argc, char *argv[]) {
    if (argc > 1 && strcmp(argv[1], "server") == 0) {
        if (argc > 2) server_ip = argv[2];
        if (argc > 3) server_port = atoi(argv[3]);

        run_server();
    } else if (argc > 1 && strcmp(argv[1], "client") == 0) {
        if (argc > 2) server_ip = argv[2];
        if (argc > 3) server_port = atoi(argv[3]);
        if (argc > 4) num_client_threads = atoi(argv[4]);
        if (argc > 5) num_requests = atoi(argv[5]);

        run_client();
    } else {
        printf("Usage: %s <server|client> [server_ip server_port num_client_threads num_requests]\n", argv[0]);
    }

    return 0;
}
