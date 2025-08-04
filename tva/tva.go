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
		check(err)
	}
	stlFile, err := os.Create(stlFilepath)
	check(err)
	defer stlFile.Close()

	stlWriter := bufio.NewWriter(stlFile)

	wg := sync.WaitGroup{}
	jobs := make(chan string, numJobs)
	rateLimiter := time.Tick(rateLimit)

	for w := 1; w <= numWorkers; w++ {
		wg.Add(1)

		go func() {
			defer wg.Done()
			hireWorker(w, jobs, stlWriter)
		}()
	}
	defer wg.Wait()

	censusFilepath := filepath.Join(".", "census.jsonl")
	censusFile, err := os.Open(censusFilepath)
	check(err)
	defer censusFile.Close()

	censusScanner := bufio.NewScanner(censusFile)
	for censusScanner.Scan() {
		<-rateLimiter

		line := censusScanner.Text()
		censusEntry := census.CensusFileEntry{}

		err := json.Unmarshal([]byte(line), &censusEntry)
		check(err)

		jobs <- censusEntry.Did
	}
	check(censusScanner.Err())
	close(jobs)
}

func hireWorker(id int, jobs <-chan string, stlWriter *bufio.Writer) {
	log.Println("worker", id, "checked in")

	ctx := context.Background()
	c := &xrpc.Client{Host: "https://public.api.bsky.app"}

	for j := range jobs {
		log.Println("job", j, "given to worker", id)

		actor := j
		cursor := ""
		for {
			output, err := bsky.FeedGetAuthorFeed(ctx, c, actor, cursor, "", true, 100)
			check(err)

			byteProfile, err := json.Marshal(output)
			check(err)

			_, err = fmt.Fprintln(stlWriter, string(byteProfile))
			check(err)
			err = stlWriter.Flush()
			check(err)

			if output.Cursor == nil {
				break
			}
			cursor = *output.Cursor
		}

		log.Println("job", j, "done by worker", id)
	}

	log.Println("worker", id, "checked out")
}

func check(e error) {
	if e != nil {
		log.Fatal(e)
	}
}
