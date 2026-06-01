// Package raft implements the Raft consensus algorithm.
package raft

import (
	"encoding/json"
	"io"
	"math/rand"
	"net/http"
	"sync"
	"time"
)

// ── constants ────────────────────────────────────────────────────────────────

const (
	electionTimeoutMin = 150 * time.Millisecond
	electionTimeoutMax = 300 * time.Millisecond
	heartbeatInterval  = 50 * time.Millisecond
)

// ── types ─────────────────────────────────────────────────────────────────────

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "unknown"
}

// LogEntry is a single entry in the Raft log.
type LogEntry struct {
	Term    int
	Command interface{}
}

// ApplyMsg is delivered to the state machine via ApplyCh.
type ApplyMsg struct {
	Index   int
	Command interface{}
}

// RequestVoteArgs / Reply
type RequestVoteArgs struct {
	Term         int    `json:"term"`
	CandidateID  string `json:"candidate_id"`
	LastLogIndex int    `json:"last_log_index"`
	LastLogTerm  int    `json:"last_log_term"`
}
type RequestVoteReply struct {
	Term        int  `json:"term"`
	VoteGranted bool `json:"vote_granted"`
}

// AppendEntriesArgs / Reply
type AppendEntriesArgs struct {
	Term         int        `json:"term"`
	LeaderID     string     `json:"leader_id"`
	PrevLogIndex int        `json:"prev_log_index"`
	PrevLogTerm  int        `json:"prev_log_term"`
	Entries      []LogEntry `json:"entries"`
	LeaderCommit int        `json:"leader_commit"`
}
type AppendEntriesReply struct {
	Term    int  `json:"term"`
	Success bool `json:"success"`
	// Optimistic back-tracking hint
	ConflictTerm  int `json:"conflict_term"`
	ConflictIndex int `json:"conflict_index"`
}

// ── Node ──────────────────────────────────────────────────────────────────────

// Node is a single Raft peer.
type Node struct {
	mu sync.Mutex

	id    string
	peers []string // addresses of all OTHER nodes

	// Persistent state
	currentTerm int
	votedFor    string
	log         []LogEntry // log[0] is a dummy entry with Term 0

	// Volatile state
	role     Role
	leaderID string

	commitIndex int
	lastApplied int

	// Leader-only volatile state
	nextIndex  map[string]int
	matchIndex map[string]int

	// Channels
	ApplyCh       chan ApplyMsg
	resetElection chan struct{}

	// HTTP client for RPCs
	client *http.Client
}

// New creates and starts a Raft node.
func New(id string, peers []string) *Node {
	n := &Node{
		id:            id,
		peers:         peers,
		currentTerm:   0,
		votedFor:      "",
		log:           []LogEntry{{Term: 0}}, // dummy entry at index 0
		role:          Follower,
		ApplyCh:       make(chan ApplyMsg, 4096),
		resetElection: make(chan struct{}, 1),
		client:        &http.Client{Timeout: 100 * time.Millisecond},
	}

	go n.electionLoop()
	go n.applyLoop()

	return n
}

// ── public API ────────────────────────────────────────────────────────────────

// Status returns the fields the harness checks via GET /status.
func (n *Node) Status() (leader bool, leaderID string, term int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role == Leader, n.leaderID, n.currentTerm
}

// TermAt returns true if log[index] has the expected term (confirms commit wasn't lost).
func (n *Node) TermAt(index, expectedTerm int) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if index <= 0 || index >= len(n.log) {
		return false
	}
	return n.log[index].Term == expectedTerm
}

// Submit proposes a command to the cluster. Returns (index, term, isLeader).
func (n *Node) Submit(cmd interface{}) (int, int, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.role != Leader {
		return 0, n.currentTerm, false
	}

	entry := LogEntry{Term: n.currentTerm, Command: cmd}
	n.log = append(n.log, entry)
	index := len(n.log) - 1
	term := n.currentTerm

	// Kick off replication without holding the mutex.
	go n.broadcastAppendEntries()

	return index, term, true
}

// ── election loop ─────────────────────────────────────────────────────────────

func (n *Node) electionTimeout() time.Duration {
	return electionTimeoutMin + time.Duration(rand.Int63n(int64(electionTimeoutMax-electionTimeoutMin)))
}

func (n *Node) electionLoop() {
	for {
		timeout := n.electionTimeout()
		select {
		case <-time.After(timeout):
			n.mu.Lock()
			if n.role != Leader {
				n.mu.Unlock()
				n.startElection()
			} else {
				n.mu.Unlock()
			}
		case <-n.resetElection:
			// Heartbeat received — restart timer.
		}
	}
}

func (n *Node) startElection() {
	n.mu.Lock()
	n.role = Candidate
	n.currentTerm++
	n.votedFor = n.id
	term := n.currentTerm
	lastIndex := len(n.log) - 1
	lastTerm := n.log[lastIndex].Term
	peers := make([]string, len(n.peers))
	copy(peers, n.peers)
	n.mu.Unlock()

	votes := 1 // vote for self
	var voteMu sync.Mutex
	needed := (len(peers)+1)/2 + 1 // majority of total cluster

	var wg sync.WaitGroup
	for _, peer := range peers {
		wg.Add(1)
		go func(peer string) {
			defer wg.Done()
			args := RequestVoteArgs{
				Term:         term,
				CandidateID:  n.id,
				LastLogIndex: lastIndex,
				LastLogTerm:  lastTerm,
			}
			var reply RequestVoteReply
			if err := n.rpcRequestVote(peer, args, &reply); err != nil {
				return
			}
			n.mu.Lock()
			if reply.Term > n.currentTerm {
				n.becomeFollower(reply.Term, "")
				n.mu.Unlock()
				return
			}
			n.mu.Unlock()

			if reply.VoteGranted {
				voteMu.Lock()
				votes++
				v := votes
				voteMu.Unlock()
				if v >= needed {
					n.mu.Lock()
					if n.role == Candidate && n.currentTerm == term {
						n.becomeLeader()
					}
					n.mu.Unlock()
				}
			}
		}(peer)
	}
}

func (n *Node) becomeLeader() {
	// Must be called with n.mu held.
	n.role = Leader
	n.leaderID = n.id
	n.nextIndex = make(map[string]int)
	n.matchIndex = make(map[string]int)
	for _, p := range n.peers {
		n.nextIndex[p] = len(n.log)
		n.matchIndex[p] = 0
	}
	go n.heartbeatLoop()
}

func (n *Node) becomeFollower(term int, leaderID string) {
	// Must be called with n.mu held.
	n.currentTerm = term
	n.role = Follower
	if leaderID != "" {
		n.leaderID = leaderID
	}
	n.votedFor = ""
	select {
	case n.resetElection <- struct{}{}:
	default:
	}
}

// ── heartbeat loop ────────────────────────────────────────────────────────────

func (n *Node) heartbeatLoop() {
	for {
		n.mu.Lock()
		if n.role != Leader {
			n.mu.Unlock()
			return
		}
		n.mu.Unlock()

		n.broadcastAppendEntries()
		time.Sleep(heartbeatInterval)
	}
}

// ── AppendEntries replication ─────────────────────────────────────────────────

func (n *Node) broadcastAppendEntries() {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return
	}
	peers := make([]string, len(n.peers))
	copy(peers, n.peers)
	n.mu.Unlock()

	for _, peer := range peers {
		go n.sendAppendEntries(peer)
	}
}

func (n *Node) sendAppendEntries(peer string) {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return
	}

	ni := n.nextIndex[peer]
	prevIndex := ni - 1
	prevTerm := 0
	if prevIndex >= 0 && prevIndex < len(n.log) {
		prevTerm = n.log[prevIndex].Term
	}

	entries := make([]LogEntry, 0)
	if ni < len(n.log) {
		entries = append(entries, n.log[ni:]...)
	}

	args := AppendEntriesArgs{
		Term:         n.currentTerm,
		LeaderID:     n.id,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	var reply AppendEntriesReply
	if err := n.rpcAppendEntries(peer, args, &reply); err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if reply.Term > n.currentTerm {
		n.becomeFollower(reply.Term, "")
		return
	}

	if n.role != Leader || n.currentTerm != args.Term {
		return
	}

	if reply.Success {
		newMatch := args.PrevLogIndex + len(args.Entries)
		if newMatch > n.matchIndex[peer] {
			n.matchIndex[peer] = newMatch
		}
		n.nextIndex[peer] = n.matchIndex[peer] + 1

		// Advance commitIndex if a majority has replicated up to N.
		n.advanceCommitIndex()
	} else {
		// Back off nextIndex.
		if reply.ConflictIndex > 0 {
			n.nextIndex[peer] = reply.ConflictIndex
		} else if n.nextIndex[peer] > 1 {
			n.nextIndex[peer]--
		}
	}
}

func (n *Node) advanceCommitIndex() {
	// Must be called with n.mu held.
	for idx := len(n.log) - 1; idx > n.commitIndex; idx-- {
		if n.log[idx].Term != n.currentTerm {
			continue
		}
		count := 1 // leader itself
		for _, p := range n.peers {
			if n.matchIndex[p] >= idx {
				count++
			}
		}
		majority := (len(n.peers)+1)/2 + 1
		if count >= majority {
			n.commitIndex = idx
			break
		}
	}
}

// ── apply loop ────────────────────────────────────────────────────────────────

func (n *Node) applyLoop() {
	for {
		time.Sleep(5 * time.Millisecond)

		n.mu.Lock()
		// Collect entries to apply without holding the mutex while sending.
		var msgs []ApplyMsg
		for n.lastApplied < n.commitIndex {
			n.lastApplied++
			msgs = append(msgs, ApplyMsg{
				Index:   n.lastApplied,
				Command: n.log[n.lastApplied].Command,
			})
		}
		n.mu.Unlock()

		// Send to applyCh WITHOUT holding the mutex — this prevents deadlock
		// when the state machine is slow or the channel is full.
		for _, msg := range msgs {
			n.ApplyCh <- msg
		}
	}
}

// ── RPC handlers (HTTP) ───────────────────────────────────────────────────────

// HandleRequestVote is the HTTP handler for /raft/request-vote.
func (n *Node) HandleRequestVote(w http.ResponseWriter, r *http.Request) {
	var args RequestVoteArgs
	if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	reply := RequestVoteReply{Term: n.currentTerm}

	if args.Term < n.currentTerm {
		json.NewEncoder(w).Encode(reply)
		return
	}

	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term, "")
	}

	lastIndex := len(n.log) - 1
	lastTerm := n.log[lastIndex].Term
	logOK := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIndex)

	if (n.votedFor == "" || n.votedFor == args.CandidateID) && logOK {
		n.votedFor = args.CandidateID
		reply.VoteGranted = true
		reply.Term = n.currentTerm
		select {
		case n.resetElection <- struct{}{}:
		default:
		}
	}

	json.NewEncoder(w).Encode(reply)
}

// HandleAppendEntries is the HTTP handler for /raft/append-entries.
func (n *Node) HandleAppendEntries(w http.ResponseWriter, r *http.Request) {
	var args AppendEntriesArgs
	if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	reply := AppendEntriesReply{Term: n.currentTerm}

	if args.Term < n.currentTerm {
		json.NewEncoder(w).Encode(reply)
		return
	}

	if args.Term > n.currentTerm || n.role != Follower {
		n.becomeFollower(args.Term, args.LeaderID)
	} else {
		n.leaderID = args.LeaderID
		select {
		case n.resetElection <- struct{}{}:
		default:
		}
	}

	// Check prevLog consistency.
	if args.PrevLogIndex > 0 {
		if args.PrevLogIndex >= len(n.log) {
			reply.ConflictIndex = len(n.log)
			json.NewEncoder(w).Encode(reply)
			return
		}
		if n.log[args.PrevLogIndex].Term != args.PrevLogTerm {
			reply.ConflictTerm = n.log[args.PrevLogIndex].Term
			for i, e := range n.log {
				if e.Term == reply.ConflictTerm {
					reply.ConflictIndex = i
					break
				}
			}
			n.log = n.log[:args.PrevLogIndex]
			json.NewEncoder(w).Encode(reply)
			return
		}
	}

	// Append new entries.
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx < len(n.log) {
			if n.log[idx].Term != entry.Term {
				n.log = n.log[:idx]
				n.log = append(n.log, entry)
			}
		} else {
			n.log = append(n.log, entry)
		}
	}

	// Advance commitIndex.
	if args.LeaderCommit > n.commitIndex {
		last := len(n.log) - 1
		if args.LeaderCommit < last {
			n.commitIndex = args.LeaderCommit
		} else {
			n.commitIndex = last
		}
	}

	reply.Success = true
	json.NewEncoder(w).Encode(reply)
}

// ── RPC callers ───────────────────────────────────────────────────────────────

func (n *Node) rpcRequestVote(peer string, args RequestVoteArgs, reply *RequestVoteReply) error {
	return n.doRPC("http://"+peer+"/raft/request-vote", args, reply)
}

func (n *Node) rpcAppendEntries(peer string, args AppendEntriesArgs, reply *AppendEntriesReply) error {
	return n.doRPC("http://"+peer+"/raft/append-entries", args, reply)
}

func (n *Node) doRPC(url string, args, reply interface{}) error {
	body, err := json.Marshal(args)
	if err != nil {
		return err
	}
	resp, err := n.client.Post(url, "application/json", jsonReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return json.NewDecoder(resp.Body).Decode(reply)
}

// ── tiny helper ───────────────────────────────────────────────────────────────

type byteReader struct {
	b   []byte
	pos int
}

func jsonReader(b []byte) *byteReader { return &byteReader{b: b} }

func (br *byteReader) Read(p []byte) (int, error) {
	if br.pos >= len(br.b) {
		return 0, io.EOF
	}
	n := copy(p, br.b[br.pos:])
	br.pos += n
	return n, nil
}


