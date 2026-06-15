package checker

import "net/http"

type Checker struct {
	client   *http.Client
	workerId int
}

func NewChecker(client *http.Client, workerId int) *Checker {
	return &Checker{
		client:   client,
		workerId: workerId,
	}
}

func (c *Checker) CheckURL(jobId int, url string) Result {
	return Result{
		URL:      url,
		JobId:    jobId,
		WorkerId: c.workerId,
	}
}
