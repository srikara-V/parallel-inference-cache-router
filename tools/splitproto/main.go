// Command splitproto groups protoc's output by API concern without
// changing any declarations. Run through make compile.
package main

import (
	"go/format"
	"log"
	"os"
	"regexp"
	"strings"
)

type section struct {
	name, start string
}

func main() {
	split("cache.pb.go", []section{
		{"operation", ""},
		{"infer", "type Namespace struct"},
		{"execute", "type Identity struct"},
		{"result", "type Result struct"},
		{"registration", "type Registration struct"},
		{"event", "type Record struct"},
		{"batch", "type Load struct"},
		{"history", "type Ack struct"},
		{"snapshot", "type Snapshot struct"},
		{"page", "type Page struct"},
		{"descriptor", "var File_api_proto_cache_proto "},
		{"types", "var file_api_proto_cache_proto_enumTypes "},
	})
	split("cache_grpc.pb.go", []section{
		{"router_client", ""},
		{"router_server", "// RouterServer is the server API"},
		{"worker_client", "const (\n\tWorker_Execute_"},
		{"worker_server", "// WorkerServer is the server API"},
		{"worker_handlers", "func _Worker_Execute_Handler"},
	})
}

func split(source string, sections []section) {
	path := "api/proto/" + source
	data, err := os.ReadFile(path)
	if err != nil {
		log.Fatal(err)
	}
	header, rest, ok := strings.Cut(string(data), "import (\n")
	imports, body, end := strings.Cut(rest, "\n)\n")
	if !ok || !end {
		log.Fatalf("missing imports in %s", source)
	}
	for i, part := range sections {
		chunk := body
		if i+1 < len(sections) {
			anchor := "\n" + sections[i+1].start
			boundary := strings.Index(body, anchor)
			if boundary < 0 {
				log.Fatalf("missing declaration %q", anchor)
			}
			chunk, body = body[:boundary], body[boundary:]
		}
		code := header + "import (\n"
		for _, line := range strings.Split(imports, "\n") {
			alias := strings.Fields(line)[0]
			if regexp.MustCompile(`\b` + regexp.QuoteMeta(alias) + `\.`).MatchString(chunk) {
				code += line + "\n"
			}
		}
		formatted, err := format.Source([]byte(code + ")\n" + chunk + "\n"))
		if err != nil {
			log.Fatal(err)
		}
		if err := os.WriteFile("api/proto/"+part.name+".pb.go", formatted, 0644); err != nil {
			log.Fatal(err)
		}
	}
	if err := os.Remove(path); err != nil {
		log.Fatal(err)
	}
}
