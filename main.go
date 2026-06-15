package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/marvinkassabian/urlchecker/checker"
)

func main() {
	var (
		inputPath  = flag.String("input", "input.json", "Path to input file containing URLs")
		workers    = flag.Int("workers", 5, "Number of workers")
		timeout    = flag.Duration("timeout", time.Second*10, "HTTP request timeout")
		outputPath = flag.String("output", "output.json", "File path to output file")
	)

	flag.Parse()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		fmt.Println("Shutting down")
		cancel()
	}()

	Run(ctx, *inputPath, *workers, *timeout, *outputPath)
}

func Run(ctx context.Context, inputPath string, workers int, timeout time.Duration, outputPath string) error {
	file, err := os.Open(inputPath)

	if err != nil {
		return err
	}

	defer file.Close()

	var input checker.Input

	if err := json.NewDecoder(file).Decode(&input); err != nil {
		return err
	}

	workerPool := checker.NewWorkerPool(&checker.Config{
		Workers:       workers,
		Timeout:       timeout,
		JobsBuffer:    3,
		ResultsBuffer: 5,
	})

	log.Printf("Starting worker pool with %d workers and timeout of %s", workers, timeout)
	workerPool.Start(ctx)

	go func() {
		log.Printf("Adding %d URLs to the worker pool", len(input.URLs))
		workerPool.AddJobs(input.URLs)
		log.Printf("Closing jobs channel")
		workerPool.CloseJobs()
	}()

	for {
		select {
		case <-ctx.Done():
			return errors.New("Context closed")
		case result, ok := <-workerPool.GetResults():
			if !ok {
				log.Printf("Finished processing results")
				return nil
			}

			log.Printf("%v", result)
		}
	}
}
