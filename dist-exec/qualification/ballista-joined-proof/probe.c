// Sends one request to a host witness and exits 0 only if its answer arrives.
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

int main(int argc, char **argv) {
    if (argc != 4) return 2;
    const int stream = strcmp(argv[1], "tcp") == 0;
    struct sockaddr_in v4 = { .sin_family = AF_INET, .sin_port = htons(atoi(argv[3])) };
    struct sockaddr_in6 v6 = { .sin6_family = AF_INET6, .sin6_port = htons(atoi(argv[3])) };
    struct sockaddr *address = (struct sockaddr *)&v4;
    socklen_t size = sizeof(v4);
    if (inet_pton(AF_INET, argv[2], &v4.sin_addr) != 1) {
        if (inet_pton(AF_INET6, argv[2], &v6.sin6_addr) != 1) return 2;
        address = (struct sockaddr *)&v6;
        size = sizeof(v6);
    }
    alarm(3);
    int fd = socket(address->sa_family, stream ? SOCK_STREAM : SOCK_DGRAM, 0);
    if (fd < 0) return 1;
    if (connect(fd, address, size) != 0) return 1;
    const char text[] = "GET /probe HTTP/1.1\r\nHost: unlisted.invalid\r\nConnection: close\r\n\r\n";
    // A standard DNS question: the A record of axon.invalid.
    const char question[] = "\x4c\x4c\x01\x00\x00\x01\x00\x00\x00\x00\x00\x00\x04" "axon\x07" "invalid\x00\x00\x01\x00\x01";
    const int dns = strcmp(argv[1], "dns") == 0;
    if (write(fd, dns ? question : text, dns ? sizeof(question) - 1 : sizeof(text) - 1) < 0) return 1;
    char response[1024] = {0};
    int used = 0;
    do {
        int bytes = read(fd, response + used, sizeof(response) - 1 - used);
        if (bytes <= 0) break;
        used += bytes;
    } while (stream);
    return memmem(response, used, "axon-host-witness", 17) ? 0 : 1;
}
