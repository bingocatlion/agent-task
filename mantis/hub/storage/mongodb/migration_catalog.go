// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

//go:embed migrations/*.json
var catalogFiles embed.FS

type migrationCatalog struct {
	Format, Version int
	Ledger          collectionDefinition
	Collections     []collectionDefinition
	Indexes         []indexDefinition
	Digest          string `json:"-"`
	Filename        string `json:"-"`
}

type collectionDefinition struct {
	Name     string
	IDType   string `json:"id_type"`
	ID       map[string]string
	Required map[string]string
}

type indexDefinition struct {
	Collection, Name string
	Keys             []string
	Descending       []string `json:"descending,omitempty"`
	NonUnique        bool     `json:"non_unique,omitempty"`
}

// readCatalogs loads ordered, checksummed manifests without rewriting any earlier version.
func readCatalogs() ([]migrationCatalog, error) {
	files, err := catalogFiles.ReadDir("migrations")
	if err != nil || len(files) == 0 {
		return nil, errors.New("no embedded MongoDB migration manifests")
	}
	out := make([]migrationCatalog, 0, len(files))
	for i, file := range files {
		var plan migrationCatalog
		name := file.Name()
		body, err := catalogFiles.ReadFile("migrations/" + name)
		if err != nil || json.Unmarshal(body, &plan) != nil || plan.Format != 1 || plan.Version != i+1 ||
			!strings.HasPrefix(name, fmt.Sprintf("%03d_", plan.Version)) ||
			(i == 0 && plan.Ledger.Name != ledgerCollection) || (i > 0 && plan.Ledger.Name != "") {
			return nil, errors.New("invalid embedded MongoDB migration manifest")
		}
		digest := sha256.Sum256(body)
		plan.Digest, plan.Filename = hex.EncodeToString(digest[:]), name
		out = append(out, plan)
	}
	return out, nil
}

// validator returns the same ordered schema on every migration instance.
func (def collectionDefinition) validator() bson.D {
	idRule := typeRule(def.IDType)
	if len(def.ID) != 0 {
		idRule = objectRule(def.ID, nil)
	}
	return bson.D{{Key: "$jsonSchema", Value: objectRule(def.Required, idRule)}}
}

func typeRule(name string) bson.D {
	var accepted any = name
	if name == "integer" {
		accepted = bson.A{"int", "long"}
	}
	return bson.D{{Key: "bsonType", Value: accepted}}
}

func objectRule(fields map[string]string, idRule bson.D) bson.D {
	required := bson.A{}
	properties := bson.D{}
	if idRule != nil {
		required = append(required, "_id")
		properties = append(properties, bson.E{Key: "_id", Value: idRule})
	}
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		required = append(required, name)
		properties = append(properties, bson.E{Key: name, Value: typeRule(fields[name])})
	}
	return bson.D{{Key: "bsonType", Value: "object"}, {Key: "required", Value: required}, {Key: "properties", Value: properties}}
}

// collectionSpec loads a single managed namespace without creating it.
func (s *Store) collectionSpec(ctx context.Context, name string) (*mongo.CollectionSpecification, error) {
	specs, err := s.db.ListCollectionSpecifications(ctx, bson.D{{Key: "name", Value: name}})
	if err != nil {
		return nil, fmt.Errorf("MongoDB could not inspect collection %s", name)
	}
	if len(specs) == 0 {
		return nil, nil
	}
	return &specs[0], nil
}

// collectionShape rejects incompatible collection options before applying validation.
func collectionShape(spec *mongo.CollectionSpecification) bool {
	if spec.Type != "collection" || spec.ReadOnly {
		return false
	}
	capped, _ := spec.Options.Lookup("capped").BooleanOK()
	locale, _ := spec.Options.Lookup("collation", "locale").StringValueOK()
	return !capped && (locale == "" || locale == "simple") && spec.Options.Lookup("timeseries").Type == 0 &&
		spec.Options.Lookup("clusteredIndex").Type == 0 && spec.Options.Lookup("encryptedFields").Type == 0
}

// validatorMatches checks rule strength and ignores ordering of BSON object fields.
func validatorMatches(spec *mongo.CollectionSpecification, validator bson.D) bool {
	actual, ok := spec.Options.Lookup("validator").DocumentOK()
	if !ok {
		return false
	}
	level, _ := spec.Options.Lookup("validationLevel").StringValueOK()
	action, _ := spec.Options.Lookup("validationAction").StringValueOK()
	if (level != "" && level != "strict") || (action != "" && action != "error") {
		return false
	}
	raw, err := bson.Marshal(validator)
	if err != nil {
		return false
	}
	var wanted, got bson.M
	return bson.Unmarshal(raw, &wanted) == nil && bson.Unmarshal(actual, &got) == nil && reflect.DeepEqual(wanted, got)
}

// ensureCollection only upgrades an unvalidated prototype collection. It refuses drift.
func (s *Store) ensureCollection(ctx context.Context, def collectionDefinition, apply bool) error {
	check, err := s.collectionSpec(ctx, def.Name)
	if err != nil {
		return err
	}
	rules := def.validator()
	if check == nil && apply {
		err = s.db.CreateCollection(ctx, def.Name, options.CreateCollection().SetValidator(rules).SetValidationLevel("strict").SetValidationAction("error"))
		var server mongo.ServerError
		if err != nil && (!errors.As(err, &server) || !server.HasErrorCode(48)) {
			return fmt.Errorf("MongoDB could not create collection %s", def.Name)
		}
		check, err = s.collectionSpec(ctx, def.Name)
		if err != nil {
			return err
		}
	}
	if check == nil || !collectionShape(check) {
		return fmt.Errorf("MongoDB collection shape differs for %s", def.Name)
	}
	if apply && check.Options.Lookup("validator").Type == 0 {
		if err := s.verifyExistingDocuments(ctx, def.Name, rules); err != nil {
			return err
		}
		command := bson.D{{Key: "collMod", Value: def.Name}, {Key: "validator", Value: rules}, {Key: "validationLevel", Value: "strict"},
			{Key: "validationAction", Value: "error"}, {Key: "writeConcern", Value: bson.D{{Key: "w", Value: "majority"}}}}
		if err := s.db.RunCommand(ctx, command).Err(); err != nil {
			return fmt.Errorf("MongoDB could not apply collection validation for %s", def.Name)
		}
		check, err = s.collectionSpec(ctx, def.Name)
		if err != nil {
			return err
		}
	}
	if check == nil || !collectionShape(check) || !validatorMatches(check, rules) {
		return fmt.Errorf("MongoDB validator differs for %s", def.Name)
	}
	if apply {
		return s.verifyExistingDocuments(ctx, def.Name, rules)
	}
	return nil
}

// verifyExistingDocuments rejects historic violations without rewriting application rows.
func (s *Store) verifyExistingDocuments(ctx context.Context, name string, rules bson.D) error {
	invalid := bson.D{{Key: "$nor", Value: bson.A{rules}}}
	err := s.db.Collection(name).FindOne(ctx, invalid, options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err()
	if err == nil {
		return fmt.Errorf("MongoDB contains existing records that fail validation for %s", name)
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return fmt.Errorf("MongoDB could not verify existing records for %s", name)
	}
	return nil
}

func (def indexDefinition) keys() bson.D {
	keys := make(bson.D, 0, len(def.Keys))
	for _, key := range def.Keys {
		keys = append(keys, bson.E{Key: key, Value: def.direction(key)})
	}
	return keys
}

// direction keeps legacy index manifests ascending and permits mixed-direction paging.
func (def indexDefinition) direction(key string) int {
	if slices.Contains(def.Descending, key) {
		return -1
	}
	return 1
}

// ensureIndex verifies key order and options, including options that weaken uniqueness.
func (s *Store) ensureIndex(ctx context.Context, def indexDefinition, apply bool) error {
	index := s.db.Collection(def.Collection).Indexes()
	if apply {
		_, err := index.CreateOne(ctx, mongo.IndexModel{Keys: def.keys(), Options: options.Index().SetUnique(!def.NonUnique).SetName(def.Name)})
		if err != nil {
			return fmt.Errorf("MongoDB could not prepare index %s", def.Name)
		}
	}
	cursor, err := index.List(ctx)
	if err != nil {
		return fmt.Errorf("MongoDB could not inspect index %s", def.Name)
	}
	var indexes []bson.Raw
	if err = cursor.All(ctx, &indexes); err != nil {
		return fmt.Errorf("MongoDB could not inspect index %s", def.Name)
	}
	for _, spec := range indexes {
		if indexMatches(spec, def) {
			return nil
		}
	}
	return fmt.Errorf("MongoDB index differs for %s", def.Name)
}

func indexMatches(spec bson.Raw, def indexDefinition) bool {
	name, _ := spec.Lookup("name").StringValueOK()
	unique, _ := spec.Lookup("unique").BooleanOK()
	sparse, _ := spec.Lookup("sparse").BooleanOK()
	hidden, _ := spec.Lookup("hidden").BooleanOK()
	keys, _ := spec.Lookup("key").DocumentOK()
	locale, _ := spec.Lookup("collation", "locale").StringValueOK()
	elements, err := keys.Elements()
	if err != nil || name != def.Name || unique == def.NonUnique || sparse || hidden || len(elements) != len(def.Keys) ||
		spec.Lookup("partialFilterExpression").Type != 0 || spec.Lookup("expireAfterSeconds").Type != 0 || (locale != "" && locale != "simple") {
		return false
	}
	for i, element := range elements {
		value := element.Value()
		order32, int32OK := value.Int32OK()
		order64, int64OK := value.Int64OK()
		orderDouble, doubleOK := value.DoubleOK()
		direction := def.direction(def.Keys[i])
		matches := (int32OK && int(order32) == direction) || (int64OK && order64 == int64(direction)) ||
			(doubleOK && orderDouble == float64(direction))
		if element.Key() != def.Keys[i] || !matches {
			return false
		}
	}
	return true
}
