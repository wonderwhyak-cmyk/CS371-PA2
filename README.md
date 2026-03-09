Final working PA2

# PA2 – UDP Client/Server Protocol

## Compile
gcc pa2_task1.c -o pa2_task1 -pthread
gcc pa2_task2.c -o pa2_task2 -pthread

## Run server
./pa2_task1 server

## Run client
./pa2_task1 client 127.0.0.1 12345 40 100000

## Example Results

Task 1 (packet loss under load)

threads=34
Total Lost Packets: 185143

Task 2 (reliable protocol)

threads=40
Total ACKed Messages: 4000000

Outputs when ran:

hondoh@node0:~$ ls
pa2_task1  pa2_task1.c  pa2_task2  pa2_task2.c
hondoh@node0:~$ ./pa2_task1 client 127.0.0.1 12345 4 100000
Average RTT: 545 us
Total Successful Responses: 400000
Total Lost Packets: 0
Total Request Rate: 7326.296387 messages/s
hondoh@node0:~$ ./pa2_task1 client 127.0.0.1 12345 4 100000
Average RTT: 567 us
Total Successful Responses: 400000
Total Lost Packets: 0
Total Request Rate: 7050.236328 messages/s
hondoh@node0:~$ ./pa2_task1 client 127.0.0.1 12345 4 100000
Average RTT: 569 us
Total Successful Responses: 400000
Total Lost Packets: 0
Total Request Rate: 7024.301758 messages/s
hondoh@node0:~$ ./pa2_task1 client 127.0.0.1 12345 4 100000
Average RTT: 539 us
Total Successful Responses: 400000
Total Lost Packets: 0
Total Request Rate: 7407.548828 messages/s
hondoh@node0:~$ ./pa2_task1 client 127.0.0.1 12345 34 100000
Average RTT: 1765 us
Total Successful Responses: 3214857
Total Lost Packets: 185143
Total Request Rate: 19262.482422 messages/s
hondoh@node0:~$ ./pa2_task1 client 127.0.0.1 12345 40 100000
^[[A^[[B^[[B^[[A^[[A^[[A
Average RTT: 1831 us
Total Successful Responses: 3738741
Total Lost Packets: 261259
Total Request Rate: 21851.816406 messages/s
hondoh@node0:~$ ./pa2_task1 client 127.0.0.1 12345 4 100000
Average RTT: 535 us
Total Successful Responses: 400000
Total Lost Packets: 0
Total Request Rate: 7466.412598 messages/s
hondoh@node0:~$ ./pa2_task1 client 127.0.0.1 12345 1 100000
Average RTT: 130 us
Total Successful Responses: 100000
Total Lost Packets: 0
Total Request Rate: 7674.354004 messages/s
hondoh@node0:~$ ./pa2_task1 client 127.0.0.1 12345 5 100000
Average RTT: 722 us
Total Successful Responses: 500000
Total Lost Packets: 0
Total Request Rate: 6921.429199 messages/s
hondoh@node0:~$ ./pa2_task1 client 127.0.0.1 12345 9 100000
Average RTT: 1209 us
Total Successful Responses: 897743
Total Lost Packets: 2257
Total Request Rate: 7442.966797 messages/s
hondoh@node0:~$ ./pa2_task1 client 127.0.0.1 12345 7 100000
Average RTT: 1146 us
Total Successful Responses: 699905
Total Lost Packets: 95
Total Request Rate: 6104.678711 messages/s
hondoh@node0:~$ ./pa2_task1 client 127.0.0.1 12345 70 100000

^C
hondoh@node0:~$ ./pa2_task2 client 127.0.0.1 12345 34 100000
Average RTT: 483 us
Total ACKed Messages: 3400000
Total Request Rate: 72873.242188 messages/s
hondoh@node0:~$ ./pa2_task2 client 127.0.0.1 12345 40 100000
Average RTT: 533 us
Total ACKed Messages: 4000000
Total Request Rate: 76356.101562 messages/s
hondoh@node0:~$ ./pa2_task2 client 127.0.0.1 12345 4 100000
Average RTT: 916 us
Total ACKed Messages: 400000
Total Request Rate: 4366.634277 messages/s
hondoh@node0:~$ ./pa2_task2 client 127.0.0.1 12345 9 100000
Average RTT: 635 us
Total ACKed Messages: 900000
Total Request Rate: 18805.320312 messages/s
hondoh@node0:~$ ./pa2_task2 client 127.0.0.1 12345 999 100000
client epoll_create1: Too many open files
hondoh@node0:~$ ./pa2_task2 client 127.0.0.1 12345 129 100000
Average RTT: 837 us
Total ACKed Messages: 12900000
Total Request Rate: 154599.109375 messages/s
hondoh@node0:~$
