package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"os"
	"path/filepath"
	"sync"

	"github.com/bluesky-social/indigo/api/bsky"
	"github.com/bluesky-social/indigo/xrpc"
	_ "github.com/mattn/go-sqlite3"
	"github.com/stanfordio/skyfall/pkg/census"
)

type SacredTimelineEntry struct {
	Did      string                    `json:"did"`
	NumPosts int64                     `json:"numPosts,omitempty"`
	Posts    []*bsky.FeedDefs_PostView `json:"posts,omitempty"`
}

func check(e error, msgs ...string) {
	if e != nil {
		for _, msg := range msgs {
			log.Println(msg)
		}
		log.Println(e)
	}
}

func main() {
	const numWorkers = 65
	const numJobs = 999_999
	const numResults = 999_999

	wg := sync.WaitGroup{}
	writerDone := make(chan bool, 1)
	jobs := make(chan string, numJobs)
	results := make(chan SacredTimelineEntry, numResults)

	stlDB := prepareOutputDB()
	go hireWriter(stlDB, results, writerDone)

	for w := 1; w <= numWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			hireWorker(w, jobs, results)
		}()
	}

	censusFile := prepareInputFile()
	hireScanner(censusFile, jobs)

	close(jobs)
	wg.Wait()
	close(results)
	<-writerDone
}

func prepareOutputFile() *os.File {
	stlFilepath := filepath.Join(".", "sacred-timeline.jsonl")

	if _, err := os.Stat(stlFilepath); err == nil {
		log.Fatalln("Output file exists at " + stlFilepath + " .")
	} else if !errors.Is(err, os.ErrNotExist) {
		check(err, "Error getting output file status, but not because it does not exist.")
	}

	stlFile, err := os.Create(stlFilepath)
	check(err, "Error creating output file.")

	return stlFile
}

func prepareOutputDB() *sql.DB {
	stlDBFilepath := filepath.Join(".", "sacred-timeline.db")

	if _, err := os.Stat(stlDBFilepath); err == nil {
		log.Fatalln("Output database file exists at " + stlDBFilepath + " .")
	} else if !errors.Is(err, os.ErrNotExist) {
		check(err, "Error getting output database file status, but not because it does not exist.")
	}

	stlDB, err := sql.Open("sqlite3", stlDBFilepath)
	if err != nil {
		log.Fatal(err)
	}

	return stlDB
}

func hireWriter(db *sql.DB, results <-chan SacredTimelineEntry, writerDone chan<- bool) {
	log.Println("writer hired")
	defer func() {
		log.Println("writer done")
		writerDone <- true
	}()

	defer db.Close()

	createTableSQL := `CREATE TABLE IF NOT EXISTS stl (did TEXT, numPosts INTEGER, posts jsonb);`
	if _, err := db.Exec(createTableSQL); err != nil {
		log.Fatal(err)
	}
	stmt, err := db.Prepare("INSERT INTO stl(did, numPosts, posts) VALUES(?, ?, ?)")
	if err != nil {
		log.Fatal(err)
	}
	defer stmt.Close()

	for output := range results {
		b, err := json.Marshal(output.Posts)
		check(err, "Error marshaling output.")

		if _, err := stmt.Exec(output.Did, output.NumPosts, b); err != nil {
			check(err, "Error inserting entry to database.")
		}
	}
}

func hireWorker(id int, jobs <-chan string, results chan<- SacredTimelineEntry) {
	log.Println("worker", id, "hired")

	ctx := context.Background()
	c := &xrpc.Client{Host: "https://public.api.bsky.app"}

	for j := range jobs {
		log.Println("worker", id, "got job", j)

		actor := j
		cursor := ""
		postsByAuthor := []*bsky.FeedDefs_PostView{}
		for {
			log.Println("worker", id, "working on job", j, "w cursor", cursor)

			output, err := bsky.FeedGetAuthorFeed(ctx, c, actor, cursor, "", true, 100)
			if err != nil {
				check(err, "Error getting author feed.", "actor: "+actor, "cursor: "+cursor)
				break
			}

			postsByAuthor = appendPostsNoReposts(postsByAuthor, output.Feed)

			if output.Cursor == nil {
				break
			}
			cursor = *output.Cursor
		}
		results <- SacredTimelineEntry{Did: j, NumPosts: int64(len(postsByAuthor)), Posts: postsByAuthor}

		log.Println("worker", id, "finished job", j)
	}

	log.Println("worker", id, "dismissed")
}

func appendPostsNoReposts(postsByAuthor []*bsky.FeedDefs_PostView, outputFeed []*bsky.FeedDefs_FeedViewPost) []*bsky.FeedDefs_PostView {
	for _, feedViewPost := range outputFeed {
		if feedViewPost.Reason != nil {
			if feedViewPost.Reason.FeedDefs_ReasonRepost != nil {
				continue
			}
		}
		postsByAuthor = append(postsByAuthor, feedViewPost.Post)
	}

	return postsByAuthor
}

func prepareInputFile() *os.File {
	censusFilepath := filepath.Join(".", "census.jsonl")

	censusFile, err := os.Open(censusFilepath)
	check(err, "Error opening input file "+censusFilepath+" .")

	return censusFile
}

func hireScanner(censusFile *os.File, jobs chan<- string) {
	log.Println("scanner hired")

	defer censusFile.Close()

	censusScanner := bufio.NewScanner(censusFile)
	for censusScanner.Scan() {
		line := censusScanner.Text()
		censusEntry := census.CensusFileEntry{}

		err := json.Unmarshal([]byte(line), &censusEntry)
		check(err, "Error unmarshaling line.", "line:"+line)

		jobs <- censusEntry.Did
	}
	check(censusScanner.Err(), "Error buffered-scanning.")

	log.Println("scanner done")
}
