#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <getopt.h>
#include <pthread.h>
#include <errno.h>
#include <sys/stat.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <dirent.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <ctype.h>
#include <time.h>

#define DEFAULT_WORKER_LIMIT 5
#define _POSIX_C_SOURCE 200809L


// Δομή παραμέτρων
typedef struct {
    char *logfile;
    char *config_file;
    int worker_limit;
    int port_number;
    int buffer_size;
} nfs_manager_config_t;

// Δομή συγχρονισμού
typedef struct {
    char *source_host;
    int source_port;
    char *source_dir;
    char *target_host;
    int target_port;
    char *target_dir;
} sync_task_t;

// Δομή για τον κυκλικό buffer
typedef struct {
    sync_task_t *tasks;
    int capacity;
    int count;
    int head;
    int tail;
    pthread_mutex_t mutex;
    pthread_cond_t not_empty;
    pthread_cond_t not_full;
} sync_buffer_t;

// Δομή για την αποθήκευση ζευγών source και target directories
typedef struct {
    char *source_host;
    int source_port;
    char *source_dir;
    char *target_host;
    int target_port;
    char *target_dir;
} directory_pair_t;

// Δυναμική λίστα για τα ζεύγη directories
typedef struct {
    directory_pair_t *pairs;
    size_t count;
    size_t capacity;
} directory_list_t;


// Δομή για την αποθήκευση πληροφοριών συγχρονισμού
typedef struct sync_info {
    char *source_host;
    int source_port;
    char *source_dir;
    char *target_host;
    int target_port;
    char *target_dir;
    char status[32];          
    time_t last_sync_time;    
    int active;               
    int error_count;          
    struct sync_info *next;   
} sync_info_t;

// Δομή για την αποθήκευση της λίστας
typedef struct {
    sync_info_t *head;
    pthread_mutex_t mutex; 
} sync_info_mem_store_t;

// Συνάρτηση για την αποστολή εντολής LIST στον nfs_client
int send_list_command(const char *host, int port, const char *source_dir, char ***file_list, int *file_count);

// Συνάρτηση για την αρχικοποίηση του buffer
void init_sync_buffer(sync_buffer_t *buffer, int capacity) {
    buffer->tasks = malloc(capacity * sizeof(sync_task_t));
    buffer->capacity = capacity;
    buffer->count = 0;
    buffer->head = 0;
    buffer->tail = 0;
    pthread_mutex_init(&buffer->mutex, NULL);
    pthread_cond_init(&buffer->not_empty, NULL);
    pthread_cond_init(&buffer->not_full, NULL);
}

// Συνάρτηση για την προσθήκη εργασίας στον buffer
void add_task_to_buffer(sync_buffer_t *buffer, const char *source, const char *target) {
    pthread_mutex_lock(&buffer->mutex);

    while (buffer->count == buffer->capacity) {
        pthread_cond_wait(&buffer->not_full, &buffer->mutex);
    }

    buffer->tasks[buffer->tail].source_dir = strdup(source);
    buffer->tasks[buffer->tail].target_dir = strdup(target);
    buffer->tail = (buffer->tail + 1) % buffer->capacity;
    buffer->count++;

    pthread_cond_signal(&buffer->not_empty);
    pthread_mutex_unlock(&buffer->mutex);
}

// Συνάρτηση για την ανάκτηση εργασίας από τον buffer
sync_task_t get_task_from_buffer(sync_buffer_t *buffer) {
    pthread_mutex_lock(&buffer->mutex);

    while (buffer->count == 0) {
        pthread_cond_wait(&buffer->not_empty, &buffer->mutex);
    }

    sync_task_t task = buffer->tasks[buffer->head];
    buffer->head = (buffer->head + 1) % buffer->capacity;
    buffer->count--;

    pthread_cond_signal(&buffer->not_full);
    pthread_mutex_unlock(&buffer->mutex);

    return task;
}


// Συνάρτηση για την απελευθέρωση του buffer
void free_sync_buffer(sync_buffer_t *buffer) {
    for (int i = 0; i < buffer->count; i++) {
        free(buffer->tasks[i].source_dir);
        free(buffer->tasks[i].target_dir);
    }
    free(buffer->tasks);
    pthread_mutex_destroy(&buffer->mutex);
    pthread_cond_destroy(&buffer->not_empty);
    pthread_cond_destroy(&buffer->not_full);
}

void log_sync_operation(const char *source_dir, const char *target_dir, const char *operation, const char *result, const char *details) {
    FILE *logfile = fopen("manager-log-file.txt", "a");
    if (!logfile) {
        perror("Failed to open manager-log-file");
        return;
    }

    time_t now = time(NULL);
    char timestamp[64];
    strftime(timestamp, sizeof(timestamp), "%Y-%m-%d %H:%M:%S", localtime(&now));

    fprintf(logfile, "[%s] [%s] [%s] [%ld] [%s] [%s] [%s]\n",
            timestamp, source_dir, target_dir, (long)pthread_self(), operation, result, details);

    fclose(logfile);
}

// Συνάρτηση που εκτελεί κάθε worker thread
void *worker_thread(void *arg) {
    sync_buffer_t *buffer = (sync_buffer_t *)arg;

    while (1) {
        // Λήψη εργασίας από τον buffer
        pthread_mutex_lock(&buffer->mutex);
        while (buffer->count == 0) {
            pthread_cond_wait(&buffer->not_empty, &buffer->mutex);
        }

        // Έλεγχος για σήμα τερματισμού
        if (buffer->count == -1) {
            pthread_mutex_unlock(&buffer->mutex);
            break;
        }

        sync_task_t task = buffer->tasks[buffer->head];
        buffer->head = (buffer->head + 1) % buffer->capacity;
        buffer->count--;

        pthread_cond_signal(&buffer->not_full);
        pthread_mutex_unlock(&buffer->mutex);

        printf("Worker thread processing: %s -> %s\n", task.source_dir, task.target_dir);

char source_path[256], source_host[64];
int source_port;
if (sscanf(task.source_dir, "%[^@]@%[^:]:%d", source_path, source_host, &source_port) != 3) {
    char details[256];
    snprintf(details, sizeof(details), "Invalid source_dir format: %s", task.source_dir);
    log_sync_operation(task.source_dir, task.target_dir, "PULL", "ERROR", details);
    continue;
}

// Σύνδεση στον nfs_client
int sock = socket(AF_INET, SOCK_STREAM, 0);
if (sock < 0) {
    char details[256];
    snprintf(details, sizeof(details), "Socket error: %s", strerror(errno));
    log_sync_operation(task.source_dir, task.target_dir, "PULL", "ERROR", details);
    continue;
}
struct sockaddr_in client_addr;
client_addr.sin_family = AF_INET;
client_addr.sin_port = htons(source_port);
if (inet_pton(AF_INET, source_host, &client_addr.sin_addr) <= 0) {
    char details[256];
    snprintf(details, sizeof(details), "inet_pton error: %s", strerror(errno));
    log_sync_operation(task.source_dir, task.target_dir, "PULL", "ERROR", details);
    close(sock);
    continue;
}
if (connect(sock, (struct sockaddr *)&client_addr, sizeof(client_addr)) < 0) {
    char details[256];
    snprintf(details, sizeof(details), "Connect error: %s", strerror(errno));
    log_sync_operation(task.source_dir, task.target_dir, "PULL", "ERROR", details);
    close(sock);
    continue;
}

// Για να στείλει την εντολή PULL
char pull_cmd[512];
snprintf(pull_cmd, sizeof(pull_cmd), "PULL %s\n", source_path);
if (send(sock, pull_cmd, strlen(pull_cmd), 0) < 0) {
    char details[256];
    snprintf(details, sizeof(details), "Send error: %s", strerror(errno));
    log_sync_operation(task.source_dir, task.target_dir, "PULL", "ERROR", details);
    close(sock);
    continue;
}

//Άνοιγμα ή δημιουργία του αρχείου στον target host
int tgt_fd = open(task.target_dir, O_WRONLY | O_CREAT | O_TRUNC, 0644);
if (tgt_fd < 0) {
    char details[256];
    snprintf(details, sizeof(details), "File: %s - %s", task.target_dir, strerror(errno));
    log_sync_operation(task.source_dir, task.target_dir, "PUSH", "ERROR", details);
    close(sock);
    continue;
}

//Για να διαβάσει το αρχείο σε chunks και να το γράψει τοπικά
char buffer[4096];
ssize_t bytes_read, bytes_written;
ssize_t total_bytes = 0;
while ((bytes_read = recv(sock, buffer, sizeof(buffer), 0)) > 0) {
    bytes_written = write(tgt_fd, buffer, bytes_read);
    if (bytes_written != bytes_read) {
        char details[256];
        snprintf(details, sizeof(details), "Write error: %s", strerror(errno));
        log_sync_operation(task.source_dir, task.target_dir, "PUSH", "ERROR", details);
        break;
    }
    total_bytes += bytes_written;
}
if (bytes_read < 0) {
    char details[256];
    snprintf(details, sizeof(details), "Recv error: %s", strerror(errno));
    log_sync_operation(task.source_dir, task.target_dir, "PULL", "ERROR", details);
} else {
    char details[256];
    snprintf(details, sizeof(details), "%ld bytes transferred", total_bytes);
    log_sync_operation(task.source_dir, task.target_dir, "PULL", "SUCCESS", details);
    log_sync_operation(task.source_dir, task.target_dir, "PUSH", "SUCCESS", details);
}
close(sock);
close(tgt_fd);

//Για το PUSH του αρχείου στον target nfs_client
char target_path[256], target_host[64];
int target_port;
if (sscanf(task.target_dir, "%[^@]@%[^:]:%d", target_path, target_host, &target_port) != 3) {
    char details[256];
    snprintf(details, sizeof(details), "Invalid target_dir format: %s", task.target_dir);
    log_sync_operation(task.source_dir, task.target_dir, "PUSH", "ERROR", details);
} else {
    // Σύνδεση στον target nfs_client
    int sock_push = socket(AF_INET, SOCK_STREAM, 0);
    if (sock_push < 0) {
        char details[256];
        snprintf(details, sizeof(details), "Socket error: %s", strerror(errno));
        log_sync_operation(task.source_dir, task.target_dir, "PUSH", "ERROR", details);
    } else {
        struct sockaddr_in target_addr;
        target_addr.sin_family = AF_INET;
        target_addr.sin_port = htons(target_port);
        if (inet_pton(AF_INET, target_host, &target_addr.sin_addr) <= 0) {
            char details[256];
            snprintf(details, sizeof(details), "inet_pton error: %s", strerror(errno));
            log_sync_operation(task.source_dir, task.target_dir, "PUSH", "ERROR", details);
            close(sock_push);
        } else if (connect(sock_push, (struct sockaddr *)&target_addr, sizeof(target_addr)) < 0) {
            char details[256];
            snprintf(details, sizeof(details), "Connect error: %s", strerror(errno));
            log_sync_operation(task.source_dir, task.target_dir, "PUSH", "ERROR", details);
            close(sock_push);
        } else {
            //Για να στείλει την εντολή PUSH
            char push_cmd[512];
            snprintf(push_cmd, sizeof(push_cmd), "PUSH %s\n", target_path);
            if (send(sock_push, push_cmd, strlen(push_cmd), 0) < 0) {
                char details[256];
                snprintf(details, sizeof(details), "Send error: %s", strerror(errno));
                log_sync_operation(task.source_dir, task.target_dir, "PUSH", "ERROR", details);
                close(sock_push);
            } else {
                // Άνοιγμα του τοπικού αρχείου για ανάγνωση
                int src_fd = open(target_path, O_RDONLY);
                if (src_fd < 0) {
                    char details[256];
                    snprintf(details, sizeof(details), "Open error: %s", strerror(errno));
                    log_sync_operation(task.source_dir, task.target_dir, "PUSH", "ERROR", details);
                } else {
                    char buffer[4096];
                    ssize_t bytes_read, bytes_sent, total_sent = 0;
                    while ((bytes_read = read(src_fd, buffer, sizeof(buffer))) > 0) {
                        bytes_sent = send(sock_push, buffer, bytes_read, 0);
                        if (bytes_sent != bytes_read) {
                            char details[256];
                            snprintf(details, sizeof(details), "Send error: %s", strerror(errno));
                            log_sync_operation(task.source_dir, task.target_dir, "PUSH", "ERROR", details);
                            break;
                        }
                        total_sent += bytes_sent;
                    }
                    if (bytes_read < 0) {
                        char details[256];
                        snprintf(details, sizeof(details), "Read error: %s", strerror(errno));
                        log_sync_operation(task.source_dir, task.target_dir, "PUSH", "ERROR", details);
                    } else {
                        char details[256];
                        snprintf(details, sizeof(details), "%ld bytes pushed", (long)total_sent);
                        log_sync_operation(task.source_dir, task.target_dir, "PUSH", "SUCCESS", details);
                    }
                    close(src_fd);
                }
                close(sock_push);
            }
        }
    }
}

        free(task.source_dir);
        free(task.target_dir);
    }

    return NULL;
}

// Συνάρτηση για την επεξεργασία εντολών από το nfs_console
void process_console_command(const char *command, sync_buffer_t *buffer, sync_info_mem_store_t *sync_store, const char *logfile, char *response) {
    (void)sync_store;
    char cmd[256];
    int parsed = sscanf(command, "%s", cmd);

    if (parsed < 1) {
        snprintf(response, 1024, "Invalid command received.\n");
        return;
    }
if (strcmp(cmd, "add") == 0) {
    char source[256], target[256];
    if (sscanf(command, "add %255s %255s", source, target) != 2) {
        snprintf(response, 1024, "Invalid add command format\n");
        return;
    }

    char source_dir[128], source_host[64];
    int source_port;
    if (sscanf(source, "%[^@]@%[^:]:%d", source_dir, source_host, &source_port) != 3) {
        snprintf(response, 1024, "Invalid source format\n");
        return;
    }

    char target_dir[128], target_host[64];
    int target_port;
    if (sscanf(target, "%[^@]@%[^:]:%d", target_dir, target_host, &target_port) != 3) {
        snprintf(response, 1024, "Invalid target format\n");
        return;
    }

    char **file_list = NULL;
    int file_count = 0;
    if (send_list_command(source_host, source_port, source_dir, &file_list, &file_count) != 0) {
        snprintf(response, 1024, "Failed to get file list from nfs_client\n");
        return;
    }

    char output_msgs[4096] = {0};
    time_t now = time(NULL);
    char timestamp[64];
    strftime(timestamp, sizeof(timestamp), "%Y-%m-%d %H:%M:%S", localtime(&now));

    for (int i = 0; i < file_count; ++i) {
        char full_source[256], full_target[256];
        snprintf(full_source, sizeof(full_source), "%s/%s@%s:%d", source_dir, file_list[i], source_host, source_port);
        snprintf(full_target, sizeof(full_target), "%s/%s@%s:%d", target_dir, file_list[i], target_host, target_port);

        // Έλεγχος αν υπάρχει ήδη στον buffer
        int already_in_queue = 0;
        pthread_mutex_lock(&buffer->mutex);
        for (int j = 0; j < buffer->count; ++j) {
            int idx = (buffer->head + j) % buffer->capacity;
            if (strcmp(buffer->tasks[idx].source_dir, full_source) == 0 &&
                strcmp(buffer->tasks[idx].target_dir, full_target) == 0) {
                already_in_queue = 1;
                break;
            }
        }
        pthread_mutex_unlock(&buffer->mutex);

        char msg[512];
        if (already_in_queue) {
            snprintf(msg, sizeof(msg), "[%s] Already in queue: %s\n", timestamp, full_source);
            strncat(output_msgs, msg, sizeof(output_msgs) - strlen(output_msgs) - 1);
        } else {
            add_task_to_buffer(buffer, full_source, full_target);
            FILE *logf = fopen(logfile, "a");
            if (logf) {
                fprintf(logf, "[%s] Added file: %s -> %s\n", timestamp, full_source, full_target);
                fclose(logf);
            }
            snprintf(msg, sizeof(msg), "[%s] Added file: %s -> %s\n", timestamp, full_source, full_target);
            strncat(output_msgs, msg, sizeof(output_msgs) - strlen(output_msgs) - 1);
        }

        free(file_list[i]);
    }
    free(file_list);

    if (output_msgs[0])
        snprintf(response, 1024, "%s", output_msgs);
    else
        snprintf(response, 1024, "No files found.\n");
    return;
}

if (strcmp(cmd, "cancel") == 0) { // Η εντολή cancel
    char cancel_source[256];
    if (sscanf(command, "cancel %255s", cancel_source) != 1) {
        snprintf(response, 1024, "Invalid cancel command format\n");
        return;
    }

    int removed = 0;
    pthread_mutex_lock(&buffer->mutex);
    int i = 0;
    while (i < buffer->count) {
        int idx = (buffer->head + i) % buffer->capacity;
        if (strncmp(buffer->tasks[idx].source_dir, cancel_source, strlen(cancel_source)) == 0) {
            free(buffer->tasks[idx].source_dir);
            free(buffer->tasks[idx].target_dir);
            for (int j = i; j < buffer->count - 1; ++j) {
                int from = (buffer->head + j + 1) % buffer->capacity;
                int to = (buffer->head + j) % buffer->capacity;
                buffer->tasks[to] = buffer->tasks[from];
            }
            buffer->tail = (buffer->tail - 1 + buffer->capacity) % buffer->capacity;
            buffer->count--;
            removed++;
        } else {
            i++;
        }
    }
    pthread_mutex_unlock(&buffer->mutex);

    // Logging για cancel
    time_t now = time(NULL);
    char timestamp[64];
    strftime(timestamp, sizeof(timestamp), "%Y-%m-%d %H:%M:%S", localtime(&now));
    if (removed > 0) {
        snprintf(response, 1024, "[%s] Synchronization stopped for %s\n", timestamp, cancel_source);

        FILE *logf = fopen(logfile, "a");
        if (logf) {
            fprintf(logf, "[%s] Synchronization stopped for %s\n", timestamp, cancel_source);
            fclose(logf);
        }
    } else {
        snprintf(response, 1024, "[%s] Directory not being synchronized: %s\n", timestamp, cancel_source);
    }

    return;
}
    if (strcmp(cmd, "shutdown") == 0) { // Η εντολή shutdown
        // Δημιουργία timestamp
        time_t now = time(NULL);
        char timestamp[64];
        strftime(timestamp, sizeof(timestamp), "%Y-%m-%d %H:%M:%S", localtime(&now));

        snprintf(response, 1024,
                 "[%s] Shutting down manager...\n"
                 "[%s] Waiting for all active workers to finish.\n"
                 "[%s] Processing remaining queued tasks.\n"
                 "[%s] Manager shutdown complete.\n",
                 timestamp, timestamp, timestamp, timestamp);

        // Δείχνει στα worker threads ότι θα τερματίσουν
        pthread_mutex_lock(&buffer->mutex);
        buffer->count = -1; // Χρησιμοποιεί το `-1` για να δείξει τον τερματισμό
        pthread_cond_broadcast(&buffer->not_empty);
        pthread_mutex_unlock(&buffer->mutex);

        return;
    }

    snprintf(response, 1024, "Unknown command: %s\n", cmd);
}

// Συνάρτηση για την εκκίνηση του server
void start_server(int port, sync_buffer_t *buffer, sync_info_mem_store_t *sync_store, const char *logfile) {
    int server_fd, client_fd;
    struct sockaddr_in server_addr, client_addr;
    socklen_t client_len = sizeof(client_addr);

    // Δημιουργία socket
    if ((server_fd = socket(AF_INET, SOCK_STREAM, 0)) == -1) {
        perror("Failed to create socket");
        exit(EXIT_FAILURE);
    }

    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(port);

    if (bind(server_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) == -1) {
        perror("Failed to bind socket");
        close(server_fd);
        exit(EXIT_FAILURE);
    }

    if (listen(server_fd, 5) == -1) {
        perror("Failed to listen on socket");
        close(server_fd);
        exit(EXIT_FAILURE);
    }
    while ((client_fd = accept(server_fd, (struct sockaddr *)&client_addr, &client_len)) != -1) {
        char buffer_data[1024];
        int bytes_read = read(client_fd, buffer_data, sizeof(buffer_data) - 1);
        if (bytes_read > 0) {
            buffer_data[bytes_read] = '\0';

            char response[1024];
            process_console_command(buffer_data, buffer, sync_store, logfile, response);

            // Αποστολή της εξόδου πίσω στο nfs_console
            if (send(client_fd, response, strlen(response), 0) < 0) {
                perror("Failed to send response to nfs_console");
            }
        }
        close(client_fd);
    }

    perror("Failed to accept connection");
    close(server_fd);
}


// Συνάρτηση για την αρχικοποίηση της λίστας directories
void init_directory_list(directory_list_t *list) {
    list->pairs = NULL;
    list->count = 0;
    list->capacity = 0;
}

// Συνάρτηση για την προσθήκη ζεύγους στη λίστα
int add_directory_pair(directory_list_t *list, const directory_pair_t *pair) {
    if (list->count == list->capacity) {
        size_t new_capacity = list->capacity == 0 ? 10 : list->capacity * 2;
        directory_pair_t *new_pairs = realloc(list->pairs, new_capacity * sizeof(directory_pair_t));
        if (!new_pairs) {
            perror("Failed to allocate memory for directory pairs");
            return -1;
        }
        list->pairs = new_pairs;
        list->capacity = new_capacity;
    }

    list->pairs[list->count].source_host = strdup(pair->source_host);
    list->pairs[list->count].source_port = pair->source_port;
    list->pairs[list->count].source_dir = strdup(pair->source_dir);
    list->pairs[list->count].target_host = strdup(pair->target_host);
    list->pairs[list->count].target_port = pair->target_port;
    list->pairs[list->count].target_dir = strdup(pair->target_dir);

    if (!list->pairs[list->count].source_host || !list->pairs[list->count].source_dir ||
        !list->pairs[list->count].target_host || !list->pairs[list->count].target_dir) {
        perror("Failed to allocate memory for directory paths");
        return -1;
    }

    list->count++;
    return 0;
}

// Συνάρτηση για την ανάλυση του config_file
int parse_config_line(const char *line, directory_pair_t *pair) {
    char source[256], target[256];
    if (sscanf(line, "%255s %255s", source, target) != 2) {
        fprintf(stderr, "Error: Invalid config line format: %s\n", line);
        return -1;
    }

    char *at_pos = strchr(source, '@');
    char *colon_pos = strchr(source, ':');
    if (!at_pos || !colon_pos || at_pos > colon_pos) {
        fprintf(stderr, "Error: Invalid source format: %s\n", source);
        return -1;
    }
    *at_pos = '\0';
    *colon_pos = '\0';
    pair->source_dir = strdup(source);
    pair->source_host = strdup(at_pos + 1);
    pair->source_port = atoi(colon_pos + 1);


    at_pos = strchr(target, '@');
    colon_pos = strchr(target, ':');
    if (!at_pos || !colon_pos || at_pos > colon_pos) {
        fprintf(stderr, "Error: Invalid target format: %s\n", target);
        return -1;
    }
    *at_pos = '\0';
    *colon_pos = '\0';
    pair->target_dir = strdup(target);
    pair->target_host = strdup(at_pos + 1);
    pair->target_port = atoi(colon_pos + 1);

    return 0;
}

// Για την ανάγνωση του config_file
int read_config_file(const char *filename, directory_list_t *list, const nfs_manager_config_t *config) {
    (void)config;
    FILE *file = fopen(filename, "r");
    if (!file) {
        perror("Failed to open config file");
        return -1;
    }

    char line[512];
    while (fgets(line, sizeof(line), file)) {
        line[strcspn(line, "\n")] = '\0';

        directory_pair_t pair;
        if (parse_config_line(line, &pair) != 0) {
            fclose(file);
            return -1;
        }

        if (add_directory_pair(list, &pair) != 0) {
            fclose(file);
            return -1;
        }
    }

    fclose(file);
    return 0;
}

// Συνάρτηση για την απελευθέρωση της λίστας directories
void free_directory_list(directory_list_t *list) {
    for (size_t i = 0; i < list->count; i++) {
        free(list->pairs[i].source_dir);
        free(list->pairs[i].target_dir);
    }
    free(list->pairs);
}

// Συνάρτηση για την εκτύπωση του nfs_manager
void print_usage(const char *prog_name) {
    fprintf(stderr, "Usage: %s -l <manager_logfile> -c <config_file> -n <worker_limit> -p <port_number> -b <bufferSize>\n", prog_name);
}

// Συνάρτηση για την αντιγραφή ενός αρχείου
int copy_file(const char *source, const char *target) {
    int src_fd = open(source, O_RDONLY);
    if (src_fd < 0) {
        perror("Failed to open source file");
        return -1;
    }

    int tgt_fd = open(target, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (tgt_fd < 0) {
        perror("Failed to open target file");
        close(src_fd);
        return -1;
    }

    char buffer[4096];
    ssize_t bytes_read, bytes_written;
    while ((bytes_read = read(src_fd, buffer, sizeof(buffer))) > 0) {
        bytes_written = write(tgt_fd, buffer, bytes_read);
        if (bytes_written != bytes_read) {
            perror("Failed to write to target file");
            close(src_fd);
            close(tgt_fd);
            return -1;
        }
    }

    close(src_fd);
    close(tgt_fd);
    return 0;
}

// Συνάρτηση για την αντιγραφή όλων των αρχείων από έναν κατάλογο
int copy_directory(const char *source_dir, const char *target_dir) {
    DIR *dir = opendir(source_dir);
    if (!dir) {
        perror("Failed to open source directory");
        return -1;
    }

    struct dirent *entry;
    struct stat st;
    char source_path[1024], target_path[1024];

    while ((entry = readdir(dir)) != NULL) {
        if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) {
            continue;
        }

        snprintf(source_path, sizeof(source_path), "%s/%s", source_dir, entry->d_name);
        snprintf(target_path, sizeof(target_path), "%s/%s", target_dir, entry->d_name);

        if (stat(source_path, &st) == 0) {
            if (S_ISDIR(st.st_mode)) {
                // Δημιουργία του target directory αν δεν υπάρχει
                mkdir(target_path, 0755);
                copy_directory(source_path, target_path);
            } else if (S_ISREG(st.st_mode)) {
                copy_file(source_path, target_path);
            }
        }
    }

    closedir(dir);
    return 0;
}


// Δημιουργία worker threads
void create_worker_threads(pthread_t *threads, int worker_limit, sync_buffer_t *buffer) {
    for (int i = 0; i < worker_limit; i++) {
        if (pthread_create(&threads[i], NULL, worker_thread, buffer) != 0) {
            perror("Failed to create worker thread");
            exit(EXIT_FAILURE);
        }
    }
}

// Συνάρτηση για την επεξεργασία των παραμέτρων γραμμής εντολών
int parse_arguments(int argc, char *argv[], nfs_manager_config_t *config) {
    int opt;
    config->worker_limit = DEFAULT_WORKER_LIMIT; // Προεπιλεγμένη τιμή για worker_limit

    while ((opt = getopt(argc, argv, "l:c:n:p:b:")) != -1) {
        switch (opt) {
            case 'l':
                config->logfile = strdup(optarg);
                break;
            case 'c':
                config->config_file = strdup(optarg);
                break;
            case 'n':
                config->worker_limit = atoi(optarg);
                if (config->worker_limit <= 0) {
                    fprintf(stderr, "Error: worker_limit must be greater than 0.\n");
                    return -1;
                }
                break;
            case 'p':
                config->port_number = atoi(optarg);
                if (config->port_number <= 0) {
                    fprintf(stderr, "Error: port_number must be greater than 0.\n");
                    return -1;
                }
                break;
            case 'b':
                config->buffer_size = atoi(optarg);
                if (config->buffer_size <= 0) {
                    fprintf(stderr, "Error: bufferSize must be greater than 0.\n");
                    return -1;
                }
                break;
            default:
                print_usage(argv[0]);
                return -1;
        }
    }

    if (!config->logfile || !config->config_file || config->port_number <= 0 || config->buffer_size <= 0) {
        print_usage(argv[0]);
        return -1;
    }

    return 0;
}


// Συνάρτηση για την αποστολή εντολής συγχρονισμού σε έναν nfs_client
int send_sync_command(const char *host, int port, const char *source_dir, const char *target_dir) {
    int sock;
    struct sockaddr_in client_addr;

    // Δημιουργία socket
    if ((sock = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
        perror("Socket creation error");
        return -1;
    }

    client_addr.sin_family = AF_INET;
    client_addr.sin_port = htons(port);

    // Μετατροπή της διεύθυνσης IP
    if (inet_pton(AF_INET, host, &client_addr.sin_addr) <= 0) {
        perror("Invalid address/Address not supported");
        close(sock);
        return -1;
    }

    // Σύνδεση στον nfs_client
    if (connect(sock, (struct sockaddr *)&client_addr, sizeof(client_addr)) < 0) {
        perror("Connection to nfs_client failed");
        close(sock);
        return -1;
    }

    char command[512];
    snprintf(command, sizeof(command), "sync %s %s", source_dir, target_dir);

    if (send(sock, command, strlen(command), 0) < 0) {
        perror("Failed to send sync command");
        close(sock);
        return -1;
    }

    close(sock);
    return 0;
}

int send_list_command(const char *host, int port, const char *source_dir, char ***file_list, int *file_count) {
    int sock;
    struct sockaddr_in client_addr;

    // Δημιουργία socket
    if ((sock = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
        perror("Socket creation error");
        return -1;
    }

    client_addr.sin_family = AF_INET;
    client_addr.sin_port = htons(port);

    // Μετατροπή της διεύθυνσης IP
    if (inet_pton(AF_INET, host, &client_addr.sin_addr) <= 0) {
        perror("Invalid address/Address not supported");
        close(sock);
        return -1;
    }

    // Σύνδεση στον nfs_client
    if (connect(sock, (struct sockaddr *)&client_addr, sizeof(client_addr)) < 0) {
        perror("Connection to nfs_client failed");
        close(sock);
        return -1;
    }

    // Αποστολή εντολής LIST
    char command[512];
    snprintf(command, sizeof(command), "LIST %s\n", source_dir);
    if (send(sock, command, strlen(command), 0) < 0) {
        perror("Failed to send LIST command");
        close(sock);
        return -1;
    }
    // Λήψη της λίστας αρχείων
    char buffer[1024];
    int bytes_read;
    *file_list = NULL;
    *file_count = 0;

   while ((bytes_read = recv(sock, buffer, sizeof(buffer) - 1, 0)) > 0) {
    buffer[bytes_read] = '\0';
    char *line = strtok(buffer, "\n");
    while (line) {
        if (strcmp(line, ".") == 0) {
            close(sock);
            return 0; 
        }
        if (strncmp(line, "ERROR:", 6) == 0) { 
            close(sock);
            return -1; 
        }
        *file_list = realloc(*file_list, (*file_count + 1) * sizeof(char *));
        (*file_list)[*file_count] = strdup(line);
        (*file_count)++;
        line = strtok(NULL, "\n");
    }
}

    close(sock);
    return 0;
}

// Αρχικοποίηση της δομής αποθήκευσης συγχρονισμών στη μνήμη
void init_sync_info_store(sync_info_mem_store_t *store) {
    store->head = NULL;
    pthread_mutex_init(&store->mutex, NULL);
}

// Προσθήκη νέας εγγραφής συγχρονισμού στη λίστα
void add_sync_info(sync_info_mem_store_t *store, const char *source_host, int source_port, const char *source_dir,
    const char *target_host, int target_port, const char *target_dir) {
sync_info_t *new_info = malloc(sizeof(sync_info_t));
if (!new_info) {
perror("Failed to allocate memory for sync_info");
return;
}

// Αντιγραφή στοιχείων στη νέα δομή συγχρονισμού
new_info->source_host = strdup(source_host);
new_info->source_port = source_port;
new_info->source_dir = strdup(source_dir);
new_info->target_host = strdup(target_host);
new_info->target_port = target_port;
new_info->target_dir = strdup(target_dir);
strcpy(new_info->status, "idle");
new_info->last_sync_time = 0;
new_info->active = 0;
new_info->error_count = 0;
new_info->next = NULL;

 // Προσθήκη στη λίστα με χρήση mutex
pthread_mutex_lock(&store->mutex);
new_info->next = store->head;
store->head = new_info;
pthread_mutex_unlock(&store->mutex);
}

// Αναζήτηση εγγραφής συγχρονισμού στη λίστα βάσει source_dir και target_dir
sync_info_t *find_sync_info(sync_info_mem_store_t *store, const char *source_dir, const char *target_dir) {
pthread_mutex_lock(&store->mutex);
sync_info_t *current = store->head;
while (current) {
if (strcmp(current->source_dir, source_dir) == 0 && strcmp(current->target_dir, target_dir) == 0) {
pthread_mutex_unlock(&store->mutex);
return current;
}
current = current->next;
}
pthread_mutex_unlock(&store->mutex);
return NULL;
}

// Για την ενημέρωση στοιχείων μιας εγγραφής συγχρονισμού
void update_sync_info(sync_info_t *info, const char *status, int active, int error_count) {
if (info) {
strcpy(info->status, status);
info->last_sync_time = time(NULL);
info->active = active;
info->error_count = error_count;
}
}

// Αποδέσμευση όλων των εγγραφών συγχρονισμού και καταστροφή του mutex
void free_sync_info_store(sync_info_mem_store_t *store) {
    pthread_mutex_lock(&store->mutex);
    sync_info_t *current = store->head;
    // Διάσχιση της λίστας και αποδέσμευση κάθε κόμβου
    while (current) {
        sync_info_t *next = current->next;
        free(current->source_host);
        free(current->source_dir);
        free(current->target_host);
        free(current->target_dir);
        free(current);
        current = next;
    }
    store->head = NULL;
    pthread_mutex_unlock(&store->mutex);
    pthread_mutex_destroy(&store->mutex);
}

// Κύρια συνάρτηση
int main(int argc, char *argv[]) {
    nfs_manager_config_t config;
    directory_list_t dir_list;
    sync_buffer_t buffer;
    sync_info_mem_store_t sync_store;
    pthread_t *worker_threads;

    // Επεξεργασία παραμέτρων γραμμής εντολών
    if (parse_arguments(argc, argv, &config) != 0) {
        return EXIT_FAILURE;
    }

    // Αρχικοποίηση της λίστας directories και του sync_store
    init_directory_list(&dir_list);
    init_sync_info_store(&sync_store);

    // Ανάγνωση του config_file
    if (read_config_file(config.config_file, &dir_list, &config) != 0) {
        fprintf(stderr, "Error: Failed to read config file.\n");
        free(config.logfile);
        free(config.config_file);
        return EXIT_FAILURE;
    }

     // Αρχικοποίηση του buffer
    init_sync_buffer(&buffer, config.buffer_size);


    for (size_t i = 0; i < dir_list.count; i++) {
    // Δημιουργία εργασίας για κάθε αρχείο στον source_dir
    char **file_list = NULL;
    int file_count = 0;
    if (send_list_command(
            dir_list.pairs[i].source_host,
            dir_list.pairs[i].source_port,
            dir_list.pairs[i].source_dir,
            &file_list,
            &file_count) == 0) {
        for (int j = 0; j < file_count; ++j) {
            char full_source[512], full_target[512];
            snprintf(full_source, sizeof(full_source), "%s/%s", dir_list.pairs[i].source_dir, file_list[j]);
            snprintf(full_target, sizeof(full_target), "%s/%s", dir_list.pairs[i].target_dir, file_list[j]);
            add_task_to_buffer(&buffer, full_source, full_target);
            free(file_list[j]);
        }
        free(file_list);
    }
}

    // Δημιουργία worker threads
    worker_threads = malloc(config.worker_limit * sizeof(pthread_t));
    create_worker_threads(worker_threads, config.worker_limit, &buffer);

    // Εκκίνηση του server για επικοινωνία με το nfs_console
    start_server(config.port_number, &buffer, &sync_store, config.logfile);

    // Αναμονή για τερματισμό των worker threads
    for (int i = 0; i < config.worker_limit; i++) {
        pthread_join(worker_threads[i], NULL);
    }

    free(worker_threads);
    free_sync_buffer(&buffer);
    free_directory_list(&dir_list);
    free_sync_info_store(&sync_store);
    free(config.logfile);
    free(config.config_file);

    return EXIT_SUCCESS;

}