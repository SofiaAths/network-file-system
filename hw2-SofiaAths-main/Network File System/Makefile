CC = gcc
# Επιλογές μεταγλώττισης:
CFLAGS = -Wall -Wextra -g
# Τα εκτελέσιμα αρχεία που θα δημιουργηθούν
TARGETS = nfs_client nfs_manager nfs_console

all: $(TARGETS)

# Μεταγλώττιση του nfs_client
nfs_client: nfs_client.c
	$(CC) $(CFLAGS) -o nfs_client nfs_client.c

# Μεταγλώττιση του nfs_manager
nfs_manager: nfs_manager.c
	$(CC) $(CFLAGS) -o nfs_manager nfs_manager.c -lpthread

# Μεταγλώττιση του nfs_console
nfs_console: nfs_console.c
	$(CC) $(CFLAGS) -o nfs_console nfs_console.c

# Καθαρισμός εκτελέσιμων και αντικειμενικών αρχείων .o
clean:
	rm -f $(TARGETS) *.o

# Δηλώνει ότι οι στόχοι "all" και "clean" δεν είναι αρχεία αλλά εντολές
.PHONY: all clean