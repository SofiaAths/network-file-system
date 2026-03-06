#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <dirent.h>
#include <errno.h>
#include <time.h> 

#define BUFFER_SIZE 4096

// Δημιουργία timestamp για την ημερομηνία και ώρα
void get_timestamp(char *buffer, size_t size) {
    time_t now = time(NULL);
    strftime(buffer, size, "%Y-%m-%d %H:%M:%S", localtime(&now));
}

// Καταγράφει events σε αρχείο log
void log_event(const char *logfile, const char *event) {
    FILE *file = fopen(logfile, "a");
    if (!file) {
        perror("Failed to open logfile");
        return;
    }

    char timestamp[64];
    get_timestamp(timestamp, sizeof(timestamp));
    fprintf(file, "[%s] %s\n", timestamp, event);
    fclose(file);
}

// Συνάρτηση για την εντολή LIST
void handle_list(int client_fd, const char *source_dir) {
    DIR *dir = opendir(source_dir);
    if (!dir) {
        dprintf(client_fd, "ERROR: %s\n.\n", strerror(errno));
        return;
    }
    struct dirent *entry;
    while ((entry = readdir(dir)) != NULL) {
        struct stat entry_stat;
        char entry_path[BUFFER_SIZE];
        // Δημιουργία αρχείου, έλεγχος αν είναι κανονικό αρχείο
        snprintf(entry_path, sizeof(entry_path), "%s/%s", source_dir, entry->d_name);
        if (stat(entry_path, &entry_stat) == 0 && S_ISREG(entry_stat.st_mode)) {
            dprintf(client_fd, "%s\n", entry->d_name);
        }
    }
    closedir(dir);
    dprintf(client_fd, "\n .\n"); // Τερματισμός της λίστας
}

// Συνάρτηση για την εντολή PULL
void handle_pull(int client_fd, const char *file_path) {
    int fd = open(file_path, O_RDONLY);
    if (fd < 0) {
        char error_message[256];
        snprintf(error_message, sizeof(error_message), "ERROR: %s\n", strerror(errno));
        send(client_fd, error_message, strlen(error_message), 0);
        return;
    }

    char buffer[BUFFER_SIZE];
    ssize_t bytes_read;
     // Ανάγνωση από αρχείο και αποστολή στον client
    while ((bytes_read = read(fd, buffer, sizeof(buffer))) > 0) {
        if (send(client_fd, buffer, bytes_read, 0) != bytes_read) {
            break;// Διακοπή σε περίπτωση σφάλματος εγγραφής
        }
    }
    close(fd);
}

// Συνάρτηση για την εντολή PUSH
void handle_push(int client_fd, const char *file_path) {
    int fd = open(file_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) {
        char error_message[256];
        snprintf(error_message, sizeof(error_message), "ERROR: %s\n", strerror(errno));
        send(client_fd, error_message, strlen(error_message), 0);
        return;
    }
    char buffer[BUFFER_SIZE];
    ssize_t bytes_read;
     // Λήψη δεδομένων και εγγραφή στο αρχείο
    while ((bytes_read = recv(client_fd, buffer, sizeof(buffer), 0)) > 0) {
        if (write(fd, buffer, bytes_read) != bytes_read) {
            break; 
        }
    }
    close(fd);
}

// Συνάρτηση για την επεξεργασία εντολών
void process_command(const char *command, int client_fd) {
    const char *logfile = "nfs_client.log";
    log_event(logfile, command);

    char cmd[16], arg1[1024];
    if (sscanf(command, "%15s %1023s", cmd, arg1) == 2) {
        if (strcmp(cmd, "LIST") == 0) {
            handle_list(client_fd, arg1);
        } else if (strcmp(cmd, "PULL") == 0) {
            handle_pull(client_fd, arg1);
        } else if (strcmp(cmd, "PUSH") == 0) {
            handle_push(client_fd, arg1);
        } else {
            // Μη έγκυρη εντολή
            char error_message[] = "Invalid command\n";
            send(client_fd, error_message, strlen(error_message), 0);
        }
    } else {
        // Μη έγκυρη μορφή εντολής
        char error_message[] = "Invalid command format\n";
        send(client_fd, error_message, strlen(error_message), 0);
    }
}

// Για καθαρισμό του αρχείου log κατά την εκκίνηση
void clear_logfile(const char *logfile) {
    FILE *file = fopen(logfile, "w");
    if (file) {
        fclose(file);
    } else {
        perror("Failed to clear logfile");
    }
}

//Κύρια συνάρτηση 
int main(int argc, char *argv[]) {
    const char *logfile = "nfs_client.log";
    clear_logfile(logfile);
if (argc != 3 || strcmp(argv[1], "-p") != 0) {
        fprintf(stderr, "Usage: %s -p <port_number>\n", argv[0]);
        return EXIT_FAILURE;
    }

    int port = atoi(argv[2]);
    int server_fd, client_fd;
    struct sockaddr_in server_addr, client_addr;
    socklen_t client_len = sizeof(client_addr);

    // Δημιουργία socket
    if ((server_fd = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
        perror("Failed to create socket");
        return EXIT_FAILURE;
    }

    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(port);

    if (bind(server_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
        perror("Failed to bind socket");
        close(server_fd);
        return EXIT_FAILURE;
    }

    // Αναμονή για εισερχόμενες συνδέσεις
    if (listen(server_fd, 5) < 0) {
        perror("Failed to listen on socket");
        close(server_fd);
        return EXIT_FAILURE;
    }

    printf("nfs_client listening on port %d...\n", port);

    // Βρόχος αποδοχής και επεξεργασίας εντολών
    while ((client_fd = accept(server_fd, (struct sockaddr *)&client_addr, &client_len)) >= 0) {
        char buffer[BUFFER_SIZE] = {0};
        int bytes_read = recv(client_fd, buffer, sizeof(buffer) - 1, 0);
        if (bytes_read > 0) {
            buffer[bytes_read] = '\0';
            process_command(buffer, client_fd);
        }
        close(client_fd);
    }

    perror("Failed to accept connection");
    close(server_fd);
    return EXIT_FAILURE;
}