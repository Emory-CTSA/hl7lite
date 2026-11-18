module hl7bench-go

go 1.26

require (
	github.com/Bugs5382/go-hl7 v1.1.1
	github.com/esequiel378/hl7 v0.1.0
)

require golang.org/x/text v0.40.0 // indirect

// Module copies under eval/benches/third_party (gitignored; owner-approved one-time fetch, ISS-315): offline builds need no go.sum.
replace github.com/esequiel378/hl7 => ../../third_party/esequiel378-hl7

replace github.com/Bugs5382/go-hl7 => ../../third_party/bugs5382-go-hl7

replace golang.org/x/text => ../../third_party/x-text
