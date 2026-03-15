# Go pgnotify playground

## Tasks

1. Create a simple database work queue table
2. Create main.go to:
- connect to db
- start producer goroutine
- make 3 worker goroutines
- use postgres notify to efficently signal to workers when new work is available

## Tools
`pgcli`: run  with -h localhost, user postgres, password postgres, database name `gotest`