/* Historical job completion metrics using sacct */

package main

import (
	"github.com/prometheus/client_golang/prometheus"
	"io/ioutil"
	"log"
	"os/exec"
	"strings"
	"time"
)

type JobHistoryMetrics struct {
	completed_24h float64
	failed_24h    float64
	cancelled_24h float64
	timeout_24h   float64
}

// Get job completion metrics from last 24 hours using sacct
func JobHistoryGetMetrics() *JobHistoryMetrics {
	return ParseJobHistoryMetrics(JobHistoryData())
}

func ParseJobHistoryMetrics(input []byte) *JobHistoryMetrics {
	var jhm JobHistoryMetrics
	lines := strings.Split(string(input), "\n")

	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		fields := strings.Split(line, "|")
		if len(fields) < 2 {
			continue
		}

		state := strings.TrimSpace(fields[1])

		switch {
		case strings.HasPrefix(state, "COMPLETED"):
			jhm.completed_24h++
		case strings.HasPrefix(state, "FAILED"):
			jhm.failed_24h++
		case strings.HasPrefix(state, "CANCELLED"):
			jhm.cancelled_24h++
		case strings.HasPrefix(state, "TIMEOUT"):
			jhm.timeout_24h++
		}
	}
	return &jhm
}

// Execute sacct to get jobs from last 24 hours
func JobHistoryData() []byte {
	// Get jobs from last 24 hours
	startTime := time.Now().Add(-24 * time.Hour).Format("2006-01-02T15:04:05")

	cmd := exec.Command("sacct",
		"-S", startTime,
		"-a",           // all users
		"-X",           // only show main job, not job steps
		"-P",           // parseable format
		"-o", "JobID,State",
		"--noheader")

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		log.Printf("Error creating pipe for sacct: %v", err)
		return []byte{}
	}

	if err := cmd.Start(); err != nil {
		log.Printf("Error starting sacct: %v", err)
		return []byte{}
	}

	out, err := ioutil.ReadAll(stdout)
	if err != nil {
		log.Printf("Error reading sacct output: %v", err)
	}

	if err := cmd.Wait(); err != nil {
		log.Printf("Error waiting for sacct: %v", err)
	}

	return out
}

// Prometheus Collector implementation
func NewJobHistoryCollector() *JobHistoryCollector {
	return &JobHistoryCollector{
		completed_24h: prometheus.NewDesc("slurm_jobs_completed_24h", "Jobs completed in last 24 hours", nil, nil),
		failed_24h:    prometheus.NewDesc("slurm_jobs_failed_24h", "Jobs failed in last 24 hours", nil, nil),
		cancelled_24h: prometheus.NewDesc("slurm_jobs_cancelled_24h", "Jobs cancelled in last 24 hours", nil, nil),
		timeout_24h:   prometheus.NewDesc("slurm_jobs_timeout_24h", "Jobs timed out in last 24 hours", nil, nil),
	}
}

type JobHistoryCollector struct {
	completed_24h *prometheus.Desc
	failed_24h    *prometheus.Desc
	cancelled_24h *prometheus.Desc
	timeout_24h   *prometheus.Desc
}

func (jhc *JobHistoryCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- jhc.completed_24h
	ch <- jhc.failed_24h
	ch <- jhc.cancelled_24h
	ch <- jhc.timeout_24h
}

func (jhc *JobHistoryCollector) Collect(ch chan<- prometheus.Metric) {
	jhm := JobHistoryGetMetrics()
	ch <- prometheus.MustNewConstMetric(jhc.completed_24h, prometheus.GaugeValue, jhm.completed_24h)
	ch <- prometheus.MustNewConstMetric(jhc.failed_24h, prometheus.GaugeValue, jhm.failed_24h)
	ch <- prometheus.MustNewConstMetric(jhc.cancelled_24h, prometheus.GaugeValue, jhm.cancelled_24h)
	ch <- prometheus.MustNewConstMetric(jhc.timeout_24h, prometheus.GaugeValue, jhm.timeout_24h)
}

