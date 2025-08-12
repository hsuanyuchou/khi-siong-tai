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
	bAuthor     []byte
	Cid         string
	bEmbed      []byte
	IndexedAt   string
	bLabels     []byte
	LikeCount   *int64
	QuoteCount  *int64
	bRecord     []byte
	ReplyCount  *int64
	RepostCount *int64
	bThreadgate []byte
	Uri         string
	bViewer     []byte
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

	const createTableSQL = `CREATE TABLE IF NOT EXISTS postViews (` +
		`author jsonb,` +
		`cid TEXT,` +
		`embed jsonb,` +
		`indexedAt TEXT,` +
		`labels jsonb,` +
		`likeCount INTEGER,` +
		`quoteCount INTEGER,` +
		`record jsonb,` +
		`replyCount INTEGER,` +
		`repostCount INTEGER,` +
		`threadgate jsonb,` +
		`uri TEXT,` +
		`viewer jsonb` +
		`);`
	if _, err := db.Exec(createTableSQL); err != nil {
		log.Fatal(err)
	}

	const insertIntoSQL = `INSERT INTO postViews (` +
		`author,` +
		`cid,` +
		`embed,` +
		`indexedAt,` +
		`labels,` +
		`likeCount,` +
		`quoteCount,` +
		`record,` +
		`replyCount,` +
		`repostCount,` +
		`threadgate,` +
		`uri,` +
		`viewer` +
		`) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	stmt, err := db.Prepare(insertIntoSQL)
	if err != nil {
		log.Fatal(err)
	}
	defer stmt.Close()

	for output := range results {
		if _, err := stmt.Exec(
			output.bAuthor,
			output.Cid,
			output.bEmbed,
			output.IndexedAt,
			output.bLabels,
			output.LikeCount,
			output.QuoteCount,
			output.bRecord,
			output.ReplyCount,
			output.RepostCount,
			output.bThreadgate,
			output.Uri,
			output.bViewer,
		); err != nil {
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
		for {
			log.Println("worker", id, "working on job", j, "w cursor", cursor)

			output, err := bsky.FeedGetAuthorFeed(ctx, c, actor, cursor, "", true, 100)
			if err != nil {
				check(err, "Error getting author feed.", "actor: "+actor, "cursor: "+cursor)
				break
			}

			for _, feedViewPost := range output.Feed {
				if feedViewPost.Reason != nil {
					if feedViewPost.Reason.FeedDefs_ReasonRepost != nil {
						continue
					}
				}

				bAuthor, err := json.Marshal(feedViewPost.Post.Author)
				check(err, "Error marshaling Author.")
				bEmbed, err := json.Marshal(feedViewPost.Post.Embed)
				check(err, "Error marshaling Embed.")
				bLabels, err := json.Marshal(feedViewPost.Post.Labels)
				check(err, "Error marshaling Labels.")
				bRecord, err := json.Marshal(feedViewPost.Post.Record)
				check(err, "Error marshaling Record.")
				bThreadgate, err := json.Marshal(feedViewPost.Post.Threadgate)
				check(err, "Error marshaling Threadgate.")
				bViewer, err := json.Marshal(feedViewPost.Post.Viewer)
				check(err, "Error marshaling Viewer.")

				results <- SacredTimelineEntry{
					bAuthor,
					feedViewPost.Post.Cid,
					bEmbed,
					feedViewPost.Post.IndexedAt,
					bLabels,
					feedViewPost.Post.LikeCount,
					feedViewPost.Post.QuoteCount,
					bRecord,
					feedViewPost.Post.ReplyCount,
					feedViewPost.Post.RepostCount,
					bThreadgate,
					feedViewPost.Post.Uri,
					bViewer,
				}
			}

			if output.Cursor == nil {
				break
			}
			cursor = *output.Cursor
		}
		log.Println("worker", id, "finished job", j)
	}
	log.Println("worker", id, "dismissed")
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
