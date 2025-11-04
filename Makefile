CC = gcc
CFLAGS = -O2 -Wall -Wextra
LDFLAGS =
TARGET = chat_server

all: $(TARGET)

$(TARGET): server.c
	$(CC) $(CFLAGS) -o $(TARGET) server.c $(LDFLAGS)

clean:
	rm -f $(TARGET) chat.log
	
