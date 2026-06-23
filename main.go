package main

import (
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"
)

type Queue struct {
	firstEntry      *QueueEntry
	lastEntry       *QueueEntry
	firstSubscriber *WaitingSubscriber
	lastSubscriber  *WaitingSubscriber
}

type QueueEntry struct {
	message string
	prev    *QueueEntry
}

type WaitingSubscriber struct {
	ch   chan string
	next *WaitingSubscriber
}

const queueNameParam = "queue_name"

var (
	queuesMap = make(map[string]*Queue)
	mutex     sync.Mutex
)

func main() {
	args := os.Args
	if len(args) < 2 {
		panic("usage: ./app <port>")
	}
	port := args[1]
	mux := http.NewServeMux()
	queueNameEndpoint := fmt.Sprintf("/{%s}", queueNameParam)
	mux.HandleFunc(queueNameEndpoint, handler)
	server := http.Server{
		Addr:    ":" + port,
		Handler: mux,
	}
	err := server.ListenAndServe()
	if err != nil {
		panic(err)
	}
}

func handler(writer http.ResponseWriter, request *http.Request) {
	queueName := request.PathValue(queueNameParam)
	if queueName == "" {
		writer.WriteHeader(http.StatusNotFound)
		return
	}
	switch request.Method {
	case http.MethodGet:
		handleGet(writer, request, queueName)
	case http.MethodPut:
		handlePut(writer, request, queueName)
	}
}

func handleGet(writer http.ResponseWriter, request *http.Request, queueName string) {
	timeoutParam := request.URL.Query().Get("timeout")
	timeout := 0
	if timeoutParam != "" {
		fmt.Sscanf(timeoutParam, "%d", &timeout)
	}

	message, found := getLastMessage(queueName)
	if found {
		fmt.Fprint(writer, message)
		return
	}

	if timeout <= 0 {
		writer.WriteHeader(http.StatusNotFound)
		return
	}

	waiter := &WaitingSubscriber{ch: make(chan string, 1)}
	addWaiter(queueName, waiter)

	select {
	case msg := <-waiter.ch:
		fmt.Fprint(writer, msg)
	case <-time.After(time.Duration(timeout) * time.Second):
		removeWaiter(queueName, waiter)
		writer.WriteHeader(http.StatusNotFound)
	}
}

func handlePut(writer http.ResponseWriter, request *http.Request, queueName string) {
	queueValue := request.URL.Query().Get("v")
	if queueValue == "" {
		writer.WriteHeader(http.StatusBadRequest)
	} else {
		putMessage(queueName, queueValue)
	}
}

func getLastMessage(queueName string) (string, bool) {
	mutex.Lock()
	defer mutex.Unlock()

	queue, ok := queuesMap[queueName]
	if !ok || queue.lastEntry == nil {
		return "", false
	}
	message := queue.lastEntry.message
	queue.lastEntry = queue.lastEntry.prev
	return message, true
}

func addWaiter(queueName string, waiter *WaitingSubscriber) {
	mutex.Lock()
	defer mutex.Unlock()

	queue, ok := queuesMap[queueName]
	if !ok {
		queue = &Queue{}
		queuesMap[queueName] = queue
	}

	if queue.lastSubscriber == nil {
		queue.firstSubscriber = waiter
		queue.lastSubscriber = waiter
	} else {
		queue.lastSubscriber.next = waiter
		queue.lastSubscriber = waiter
	}
}

func removeWaiter(queueName string, waiter *WaitingSubscriber) {
	mutex.Lock()
	defer mutex.Unlock()

	queue, ok := queuesMap[queueName]
	if !ok {
		return
	}

	var prev *WaitingSubscriber
	cur := queue.firstSubscriber
	for cur != nil {
		if cur == waiter {
			if prev == nil {
				queue.firstSubscriber = cur.next
			} else {
				prev.next = cur.next
			}
			if cur.next == nil {
				queue.lastSubscriber = prev
			}
			return
		}
		prev = cur
		cur = cur.next
	}
}

func putMessage(queueName string, message string) {
	mutex.Lock()
	defer mutex.Unlock()

	queue, ok := queuesMap[queueName]
	if !ok {
		queue = &Queue{}
		queuesMap[queueName] = queue
	}

	if queue.firstSubscriber != nil {
		waiter := queue.firstSubscriber
		queue.firstSubscriber = waiter.next
		if queue.firstSubscriber == nil {
			queue.lastSubscriber = nil
		}
		waiter.ch <- message
		return
	}

	newEntry := &QueueEntry{message: message}
	if queue.firstEntry == nil {
		queue.firstEntry = newEntry
		queue.lastEntry = newEntry
	} else {
		queue.firstEntry.prev = newEntry
		queue.firstEntry = newEntry
	}
}
