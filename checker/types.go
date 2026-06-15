package checker

type Input struct {
	URLs []string `json:"urls"`
}

type Result struct {
	URL      string
	JobId    int
	WorkerId int
}

type Job struct {
	Id  int
	URL string
}
