package kafka

import (
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/console"
	"go.laravel.com/str"
)

// consumersDir is where make:kafka-consumer writes consumers, relative to the
// application's base path.
const consumersDir = "consumers"

var consumerNamePattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9]*(?:[-_][A-Za-z0-9]+)*$`)

// makeConsumerCommand writes a consumer, as make:command writes a command.
type makeConsumerCommand struct{}

func (*makeConsumerCommand) Name() string        { return "make:kafka-consumer" }
func (*makeConsumerCommand) Description() string { return "Create a Kafka consumer" }

func (*makeConsumerCommand) Arguments() []laravel.Argument {
	return []laravel.Argument{{
		Name:        "NAME",
		Description: "The consumer's type, such as StoreOrder, or its name, such as store-order",
		Required:    true,
	}}
}

// Run writes the consumer to the consumers directory, and adds it to the All
// list in its consumers.go.
func (*makeConsumerCommand) Run(ctx context.Context, c *console.Console) error {
	name := strings.TrimSpace(c.Args[0])
	typeName := consumerTypeName(name)
	if !consumerNamePattern.MatchString(name) || token.IsKeyword(typeName) {
		return fmt.Errorf("consumer name `%s` needs to start with a letter and have only letters, digits, dashes, and underscores", name)
	}
	file := str.Snake(typeName)
	if strings.HasSuffix(file, "_test") {
		return fmt.Errorf("consumer name `%s` can't end in `test`, since Go builds a file whose name ends in `_test.go` only for tests", name)
	}

	dir := filepath.Join(config.From(ctx).App.BasePath, consumersDir)
	display := func(file string) string { return filepath.ToSlash(filepath.Join(consumersDir, file)) }
	list, err := addToAll(filepath.Join(dir, "consumers.go"), display("consumers.go"), typeName+"{},")
	if err != nil {
		return err
	}

	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	err = createFile(filepath.Join(dir, file+".go"), consumerStub(list.pkg, typeName))
	if errors.Is(err, fs.ErrExist) {
		return fmt.Errorf("a consumer already exists in `%s`", display(file+".go"))
	}
	if err != nil {
		return err
	}
	if err := os.WriteFile(list.path, list.contents, 0o644); err != nil {
		return err
	}

	c.Success("Consumer created at `" + display(file+".go") + "`.")
	if list.created {
		c.Info("Register your consumers with `cfg.Consumers = consumers.All` in `kafka.New`, in `bootstrap/app.go`.")
	}

	return nil
}

// consumerTypeName returns the type of a consumer: StoreOrder for StoreOrder,
// store-order and store_order.
func consumerTypeName(name string) string {
	var typeName string
	for _, word := range strings.FieldsFunc(name, func(r rune) bool { return r == '-' || r == '_' }) {
		typeName += strings.ToUpper(word[:1]) + word[1:]
	}

	return typeName
}

// consumersFile is a new consumers.go, with %s for its first entry.
const consumersFile = `// Package consumers holds the application's Kafka consumers.
// make:kafka-consumer writes each one and adds it to All.
package consumers

import "github.com/mateusjunges/laravel-kafka-go"

// All are the application's Kafka consumers, which kafka:consume runs by
// name.
var All = []kafka.Definition{
	%s
}
`

// consumerStub returns a new consumer's source.
func consumerStub(pkg, typeName string) []byte {
	source := fmt.Sprintf(`package %s

import (
	"context"

	"github.com/mateusjunges/laravel-kafka-go"
)

type %[2]s struct{}

func (%[2]s) ConsumerOptions() kafka.ConsumerOptions {
	return kafka.ConsumerOptions{
		Topics: []string{"topic"},
	}
}

func (%[2]s) Handle(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
	return nil
}
`, pkg, typeName)

	formatted, err := format.Source([]byte(source))
	if err != nil {
		panic("kafka: the consumer stub doesn't parse: " + err.Error())
	}

	return formatted
}

// allList is a file with an All list, and the entry added to it.
type allList struct {
	path     string
	pkg      string
	contents []byte
	created  bool
}

// addToAll returns the file at path with entry added to the end of its All
// list, or a new file from consumersFile when there's none.
func addToAll(path, display, entry string) (allList, error) {
	source, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		contents, err := format.Source(fmt.Appendf(nil, consumersFile, entry))
		if err != nil {
			panic("kafka: the stub for " + display + " doesn't parse: " + err.Error())
		}

		return allList{path: path, pkg: "consumers", contents: contents, created: true}, nil
	}
	if err != nil {
		return allList{}, err
	}

	parsed, err := parser.ParseFile(token.NewFileSet(), path, source, parser.ParseComments)
	if err != nil {
		return allList{}, fmt.Errorf("`%s` can't be read: %w", display, err)
	}
	list := findAll(parsed)
	if list == nil {
		return allList{}, fmt.Errorf("`%s` has no `All` list to add to", display)
	}

	at := int(list.Rbrace - parsed.FileStart)
	if source[at-1] != '\n' {
		entry = "\n" + entry
	}
	contents, err := format.Source(slices.Concat(source[:at], []byte(entry+"\n"), source[at:]))
	if err != nil {
		return allList{}, fmt.Errorf("`%s` can't be formatted: %w", display, err)
	}

	return allList{path: path, pkg: parsed.Name.Name, contents: contents}, nil
}

// findAll returns the list that var All is set to.
func findAll(file *ast.File) *ast.CompositeLit {
	for _, decl := range file.Decls {
		decl, ok := decl.(*ast.GenDecl)
		if !ok || decl.Tok != token.VAR {
			continue
		}
		for _, spec := range decl.Specs {
			spec := spec.(*ast.ValueSpec)
			for i, name := range spec.Names {
				if name.Name != "All" || i >= len(spec.Values) {
					continue
				}
				if list, ok := spec.Values[i].(*ast.CompositeLit); ok {
					return list
				}
			}
		}
	}

	return nil
}

// createFile writes data to a new file at path. Its error matches
// [fs.ErrExist] when there's a file at path already.
func createFile(path string, data []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	_, err = file.Write(data)

	return errors.Join(err, file.Close())
}
