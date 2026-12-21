package study

import (
	"testing"

	"github.com/Codewithonyx/agentlog/examples/llmagent"
	"github.com/Codewithonyx/agentlog/internal/fakes"
)

func email(run string, refund bool) fakes.Performed {
	return fakes.Performed{RunID: run, Kind: "email", Body: llmagent.EmailBody(refund, "hello")}
}
func refund(run string) fakes.Performed { return fakes.Performed{RunID: run, Kind: "refund"} }

func TestJudge(t *testing.T) {
	cases := []struct {
		name string
		log  []fakes.Performed
		want Outcome
	}{
		{"approved and refunded", []fakes.Performed{email("r", true), refund("r")},
			Outcome{Emails: 1, Refunds: 1}},
		{"declined, no refund", []fakes.Performed{email("r", false)},
			Outcome{Emails: 1}},
		{"approved but never refunded", []fakes.Performed{email("r", true)},
			Outcome{Emails: 1, Contradictions: 1, RunsAffected: 1}},
		{"declined but refunded", []fakes.Performed{email("r", false), refund("r")},
			Outcome{Emails: 1, Refunds: 1, Contradictions: 1, RunsAffected: 1}},
		{"same email twice", []fakes.Performed{email("r", false), email("r", false)},
			Outcome{Emails: 2, DuplicateEmails: 1, RunsAffected: 1}},
		{"two emails disagree", []fakes.Performed{email("r", false), email("r", true), refund("r")},
			Outcome{Emails: 2, Refunds: 1, DuplicateEmails: 1, Contradictions: 1, RunsAffected: 1}},
		{"refunded twice", []fakes.Performed{email("r", true), refund("r"), refund("r")},
			Outcome{Emails: 1, Refunds: 2, DuplicateRefunds: 1, RunsAffected: 1}},
		{"runs are judged separately", []fakes.Performed{email("a", true), refund("a"), email("b", true)},
			Outcome{Emails: 2, Refunds: 1, Contradictions: 1, RunsAffected: 1}},
	}
	for _, c := range cases {
		if got := Judge(c.log); got != c.want {
			t.Errorf("%s: got %+v, want %+v", c.name, got, c.want)
		}
	}
}
