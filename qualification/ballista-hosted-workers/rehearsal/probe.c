#include <arpa/inet.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

int main(int argc, char **argv) {
    if (argc == 1) {
        sleep(65);
        execl("/opt/axon/bin/supervisor", "supervisor", (char *)0);
        return 2;
    }
    if (argc != 3) return 2;
    struct sockaddr_in addr = { .sin_family = AF_INET, .sin_port = htons(atoi(argv[2])) };
    if (inet_pton(AF_INET, argv[1], &addr.sin_addr) != 1) return 2;
    alarm(3);
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return 2;
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) return 1;
    const char request[] = "GET /probe HTTP/1.1\r\nHost: unlisted.invalid\r\nConnection: close\r\n\r\n";
    if (write(fd, request, sizeof(request) - 1) < 0) return 1;
    char response[1024] = {0};
    int used = 0;
    for (;;) {
        int bytes = read(fd, response + used, sizeof(response) - 1 - used);
        if (bytes <= 0) break;
        used += bytes;
    }
    return strstr(response, "axon-host-witness") ? 0 : 1;
}
