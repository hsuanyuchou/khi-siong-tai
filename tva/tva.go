package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/bluesky-social/indigo/api/bsky"
	"github.com/bluesky-social/indigo/xrpc"
	"github.com/stanfordio/skyfall/pkg/census"
)

func main() {
	const numWorkers = 3
	const numJobs = 999_999
	const rateLimit = 1_000 * time.Millisecond

	stlFilepath := filepath.Join(".", "sacred-timeline.jsonl")
	if _, err := os.Stat(stlFilepath); err == nil {
		log.Fatalln(stlFilepath, "exists. Move it elsewhere before retry.")
	} else if !errors.Is(err, os.ErrNotExist) {
		check(err, "l29")
	}
	stlFile, err := os.Create(stlFilepath)
	check(err, "l32")
	defer stlFile.Close()

	stlWriter := bufio.NewWriter(stlFile)

	wg := sync.WaitGroup{}
	jobs := make(chan string, numJobs)
	rateLimiter := time.Tick(rateLimit)

	for w := 1; w <= numWorkers; w++ {
		wg.Add(1)

		go func() {
			defer wg.Done()
			hireWorker(w, jobs, stlWriter, rateLimiter)
		}()
	}
	defer wg.Wait()

	censusFilepath := filepath.Join(".", "census.jsonl")
	censusFile, err := os.Open(censusFilepath)
	check(err, "l53")
	defer censusFile.Close()

	censusScanner := bufio.NewScanner(censusFile)
	for censusScanner.Scan() {

		line := censusScanner.Text()
		censusEntry := census.CensusFileEntry{}

		err := json.Unmarshal([]byte(line), &censusEntry)
		check(err, "l64")

		jobs <- censusEntry.Did
	}
	check(censusScanner.Err(), "l68")
	close(jobs)
}

func hireWorker(id int, jobs <-chan string, stlWriter *bufio.Writer, rateLimiter <-chan time.Time) {
	log.Println("worker", id, "hired")

	ctx := context.Background()
	c := &xrpc.Client{Host: "https://public.api.bsky.app"}

	for j := range jobs {
		log.Println("worker", id, "got job", j)

		actor := j
		cursor := ""
		for {
			<-rateLimiter
			log.Println("worker", id, "working on job", j[:14], "w cursor", cursor)

			output, err := bsky.FeedGetAuthorFeed(ctx, c, actor, cursor, "", true, 100)
			check(err, "l85", "actor: "+actor, "cursor: "+cursor)

			byteProfile, err := json.Marshal(output)
			check(err, "l88", "actor: "+actor, "cursor: "+cursor)

			_, err = fmt.Fprintln(stlWriter, string(byteProfile))
			check(err, "l91", "actor: "+actor, "cursor: "+cursor)
			err = stlWriter.Flush()
			check(err, "l93", "actor: "+actor, "cursor: "+cursor)

			if output.Cursor == nil {
				break
			}
			cursor = *output.Cursor
		}

		log.Println("worker", id, "finished job", j)
	}

	log.Println("worker", id, "dismissed")
}

func check(e error, msgs ...string) {
	if e != nil {
		for _, msg := range msgs {
			log.Println(msg)
		}
		log.Println(e)
	}
}
