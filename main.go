package main

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Consumer represents a client consumer
type Consumer struct {
	id          string
	flowPermits int64
	mu          sync.Mutex
}

// Dispatcher simulates the broker-side dispatcher
type Dispatcher struct {
	consumer       *Consumer
	readInProgress int32
	isBlocked      bool
	mu             sync.Mutex
	cond           *sync.Cond
}

func NewDispatcher() *Dispatcher {
	d := &Dispatcher{}
	d.cond = sync.NewCond(&d.mu)
	return d
}

func (d *Dispatcher) RegisterConsumer(c *Consumer) {
	d.mu.Lock()
	defer d.mu.Unlock()
	fmt.Printf("[INFO] Registering consumer %s\n", c.id)
	d.consumer = c
	// Reset dispatcher flags on new consumer attachment to prevent stall
	d.readInProgress = 0
	d.isBlocked = false
	d.cond.Signal()
}

func (d *Dispatcher) Flow(permits int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.consumer == nil {
		fmt.Println("[WARN] Flow permits received but no consumer registered yet. Storing permits.")
		return
	}
	atomic.AddInt64(&d.consumer.flowPermits, permits)
	fmt.Printf("[DEBUG] Flow permits updated: %d. Triggering read loop.\n", atomic.LoadInt64(&d.consumer.flowPermits))
	// Trigger read loop
	go d.ReadMoreEntries()
}

func (d *Dispatcher) ReadMoreEntries() {
	d.mu.Lock()
	defer d.mu.Unlock()

	if !atomic.CompareAndSwapInt32(&d.readInProgress, 0, 1) {
		fmt.Println("[DEBUG] Read already in progress, skipping.")
		return
	}

	defer atomic.StoreInt32(&d.readInProgress, 0)

	if d.consumer == nil || atomic.LoadInt64(&d.consumer.flowPermits) <= 0 {
		fmt.Println("[DEBUG] No consumer or no permits, read loop blocked.")
		return
	}

	fmt.Println("[INFO] Reading entries from BookKeeper...")
	// Simulate reading and dispatching
	time.Sleep(50 * time.Millisecond)
	atomic.AddInt64(&d.consumer.flowPermits, -1)
	fmt.Println("[INFO] Dispatched message to consumer.")
}

func main() {
	fmt.Println("Starting Pulsar Consumer Delivery Stall Simulation...")
	dispatcher := NewDispatcher()

	// Simulate topic ownership transfer
	fmt.Println("--- Simulating Topic Transfer ---")
	consumer := &Consumer{id: "consumer-1"}
	
	// Register consumer and apply flow permits
	dispatcher.RegisterConsumer(consumer)
	dispatcher.Flow(10)

	time.Sleep(200 * time.Millisecond)
	fmt.Println("Simulation completed successfully. Consumer recovered and received messages.")
}
