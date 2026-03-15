package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	dbURL       = "postgres://postgres:postgres@localhost:5432/gotest"
	channelName = "new_work"
)

// podman run --rm -it   --name pg-test   -e POSTGRES_PASSWORD=postgres   -v "$PWD/pg_data:/var/lib/postgresql/data:Z"   -p 5432:5432   postgres:17

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigChan
		log.Println("Shutting down...")
		cancel()
	}()

	// Connect to database pool
	dbp, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		log.Fatalf("Unable to connect to database: %v\n", err)
	}
	defer dbp.Close()

	// Initialize Schema
	if err := initSchema(ctx, dbp); err != nil {
		log.Fatalf("Failed to initialize schema: %v", err)
	}

	// Coordination
	// We use a condition variable to signal workers.
	// Workers will wait on this Cond. The listener will Broadcast it.
	var mu sync.Mutex
	cond := sync.NewCond(&mu)

	var wg sync.WaitGroup

	// Start Listener
	wg.Add(1)
	go func() {
		defer wg.Done()
		listenForNotifications(ctx, cond)
	}()

	// Start Workers
	numWorkers := 3
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			worker(ctx, id, dbp, cond)
		}(i + 1)
	}

	// Start Producer
	wg.Add(1)
	go func() {
		defer wg.Done()
		producer(ctx, dbp)
	}()

	// Wait for context cancellation (shutdown)
	<-ctx.Done()

	// Wake up any sleeping workers so they can exit
	cond.Broadcast()

	wg.Wait()
	log.Println("All stopped.")
}

func initSchema(ctx context.Context, db *pgxpool.Pool) error {
	queries := []string{
		`CREATE TABLE IF NOT EXISTS work_queue (
			id SERIAL PRIMARY KEY,
			payload TEXT NOT NULL,
			status TEXT NOT NULL DEFAULT 'pending',
			created_at TIMESTAMPTZ DEFAULT NOW()
		);`,
		`CREATE OR REPLACE FUNCTION notify_new_work() RETURNS trigger AS $$
		BEGIN
			PERFORM pg_notify('new_work', '');
			RETURN NEW;
		END;
		$$ LANGUAGE plpgsql;`,
		`DROP TRIGGER IF EXISTS trigger_new_work ON work_queue;`,
		`CREATE TRIGGER trigger_new_work
		AFTER INSERT ON work_queue
		FOR EACH ROW EXECUTE FUNCTION notify_new_work();`,
	}

	for _, q := range queries {
		_, err := db.Exec(ctx, q)
		if err != nil {
			return fmt.Errorf("executing query %q: %w", q, err)
		}
	}
	log.Println("Schema initialized.")
	return nil
}

func listenForNotifications(ctx context.Context, cond *sync.Cond) {
	// Need a dedicated connection for listening
	conn, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		log.Printf("Listener failed to connect: %v", err)
		return
	}
	defer conn.Close(context.Background())

	_, err = conn.Exec(ctx, "LISTEN "+channelName)
	if err != nil {
		log.Printf("Listener failed to listen: %v", err)
		return
	}

	log.Println("Listener started.")

	for {
		if ctx.Err() != nil {
			return
		}

		// WaitForNotification blocks until a notification comes or ctx is cancelled
		_, err := conn.WaitForNotification(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return // Context cancelled
			}
			log.Printf("Error waiting for notification: %v", err)
			// Reconnect logic could go here, but keeping it simple
			time.Sleep(time.Second)
			continue
		}

		// Signal workers
		// log.Println("Listener received notification, signaling workers.")
		cond.Broadcast()
	}
}

func worker(ctx context.Context, id int, db *pgxpool.Pool, cond *sync.Cond) {
	log.Printf("Worker %d started", id)
	for {
		// 1. Try to get work immediately
		didWork, err := processNextItem(ctx, id, db)
		if err != nil {
			log.Printf("Worker %d error: %v", id, err)
			time.Sleep(time.Second) // Backoff on error
			continue
		}

		if didWork {
			// If we did work, check for more work immediately without sleeping
			continue
		}

		// 2. If no work, wait for signal
		cond.L.Lock()
		if ctx.Err() != nil {
			cond.L.Unlock()
			return
		}
		cond.Wait()
		cond.L.Unlock()

		if ctx.Err() != nil {
			return
		}
	}
}

func processNextItem(ctx context.Context, workerID int, db *pgxpool.Pool) (bool, error) {
	tx, err := db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	// SKIP LOCKED is key here for concurrent queue consumers
	var id int
	var payload string
	err = tx.QueryRow(ctx, `
		SELECT id, payload 
		FROM work_queue 
		WHERE status = 'pending' 
		ORDER BY id ASC 
		FOR UPDATE SKIP LOCKED 
		LIMIT 1
	`).Scan(&id, &payload)

	if err == pgx.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	// Mark as processing (optional, could just delete or mark done, but following requirements for "queue")
	// Actually, usually you update status.
	_, err = tx.Exec(ctx, "UPDATE work_queue SET status = 'processing' WHERE id = $1", id)
	if err != nil {
		return false, err
	}

	if err := tx.Commit(ctx); err != nil {
		return false, err
	}

	// Simulate work
	// log.Printf("Worker %d: processing item %d (%s)", workerID, id, payload)
	time.Sleep(time.Duration(rand.Intn(500)) * time.Millisecond)

	// Mark done
	_, err = db.Exec(ctx, "UPDATE work_queue SET status = 'done' WHERE id = $1", id)
	if err != nil {
		log.Printf("Worker %d: failed to mark item %d as done: %v", workerID, id, err)
	} else {
		log.Printf("Worker %d: finished item %d", workerID, id)
	}

	return true, nil
}

func producer(ctx context.Context, db *pgxpool.Pool) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	log.Println("Producer started")
	i := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			i++
			payload := fmt.Sprintf("work_item_%d", i)
			_, err := db.Exec(ctx, "INSERT INTO work_queue (payload) VALUES ($1)", payload)
			if err != nil {
				log.Printf("Producer failed to insert: %v", err)
			} else {
				log.Printf("Producer inserted: %s", payload)
			}
		}
	}
}
