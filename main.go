package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"
)

type waiter struct {
	ch chan string
}

type queue struct {
	msgs    []string
	waiters []*waiter
}

var (
	mu sync.Mutex
	qs = map[string]*queue{}
)

func getq(name string) *queue {
	q := qs[name]
	if q == nil {
		q = &queue{}
		qs[name] = q
	}
	return q
}

func removeWaiter(q *queue, w *waiter) {
	for i, x := range q.waiters {
		if x == w {
			q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
			return
		}
	}
}

func handler(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Path[1:]
	if name == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	switch r.Method {

	case http.MethodPut:
		v := r.URL.Query().Get("v")
		if v == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		mu.Lock()
		q := getq(name)

		for len(q.waiters) > 0 {
			x := q.waiters[0]
			q.waiters = q.waiters[1:]

			select {
			case x.ch <- v:
				mu.Unlock()
				w.WriteHeader(http.StatusOK)
				return
			default:
			}
		}

		q.msgs = append(q.msgs, v)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)

	case http.MethodGet:
		mu.Lock()
		q := getq(name)

		if len(q.msgs) > 0 {
			v := q.msgs[0]
			q.msgs = q.msgs[1:]
			mu.Unlock()
			w.Write([]byte(v))
			return
		}

		n := r.URL.Query().Get("timeout")
		if n == "" {
			mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
			return
		}

		d, err := time.ParseDuration(n + "s")
		if err != nil {
			mu.Unlock()
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		x := &waiter{ch: make(chan string, 1)}
		q.waiters = append(q.waiters, x)
		mu.Unlock()

		ctx, cancel := context.WithTimeout(r.Context(), d)
		defer cancel()

		select {
		case v := <-x.ch:
			w.Write([]byte(v))

		case <-ctx.Done():
			mu.Lock()
			removeWaiter(q, x)
			mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
		}

	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func main() {
	port := "8080"
	if len(os.Args) > 1 {
		port = os.Args[1]
	}

	fmt.Printf("server started on :%s\n", port)

	http.HandleFunc("/", handler)

	if err := http.ListenAndServe(":"+port, nil); err != nil {
		fmt.Println(err)
	}
}
