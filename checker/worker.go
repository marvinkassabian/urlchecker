package checker

import (
	"context"
	"log"
	"net/http"
	"sync"
	"time"
)

type WorkerPool struct {
	workers    int
	timeout    time.Duration
	jobs       chan Job
	results    chan Result
	wg         sync.WaitGroup
	cancelFunc context.CancelFunc
}

type Config struct {
	Workers       int
	Timeout       time.Duration
	JobsBuffer    int
	ResultsBuffer int
}

func DefaultConfig() *Config {
	return &Config{
		Workers:       5,
		Timeout:       10 * time.Second,
		JobsBuffer:    100,
		ResultsBuffer: 100,
	}
}

func NewWorkerPool(config *Config) *WorkerPool {
	if config == nil {
		config = DefaultConfig()
	}

	return &WorkerPool{
		workers: config.Workers,
		timeout: config.Timeout,
		jobs:    make(chan Job, config.JobsBuffer),
		results: make(chan Result, config.ResultsBuffer),
	}
}

func (p *WorkerPool) AddJobs(urls []string) {
	log.Printf("Adding %d jobs to the pool", len(urls))
	for i, url := range urls {
		p.AddJob(i, url)
	}
}

func (p *WorkerPool) AddJob(jobId int, url string) {
	log.Printf("Adding job: %s", url)
	p.jobs <- Job{Id: jobId, URL: url}
}

func (p *WorkerPool) Start(ctx context.Context) {
	poolCtx, cancel := context.WithCancel(ctx)
	p.cancelFunc = cancel

	for i := range p.workers {
		p.wg.Add(1)
		go p.startWorker(poolCtx, i)
	}

	go func() {
		log.Printf("Waiting for workers to finish")
		p.wg.Wait()

		log.Printf("All workers finished, closing results channel")
		close(p.results)
	}()
}

func (p *WorkerPool) CloseJobs() {
	close(p.jobs)
}

func (p *WorkerPool) GetResults() <-chan Result {
	return p.results
}

func (p *WorkerPool) startWorker(ctx context.Context, workerId int) {
	defer p.wg.Done()
	log.Printf("[%d] Worker started", workerId)

	checker := NewChecker(&http.Client{
		Timeout: p.timeout,
	}, workerId)

	for {
		select {
		case <-ctx.Done():
			log.Printf("[%d] Worker shutting down", workerId)
			return
		case job, ok := <-p.jobs:
			if !ok {
				log.Printf("[%d] Job channel closed", workerId)
				return
			}

			log.Printf("[%d:%d] Checking URL: %s", workerId, job.Id, job.URL)
			result := checker.CheckURL(job.Id, job.URL)

			select {
			case <-ctx.Done():
				log.Printf("[%d:%d] Worker shutting down", workerId, job.Id)
				return
			case p.results <- result:
				log.Printf("[%d:%d] Result sent successfully", workerId, job.Id)
			}
		}
	}
}
