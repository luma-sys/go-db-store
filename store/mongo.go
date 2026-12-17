package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/luma-sys/go-db-store/page"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

type mongoStore[T any] struct {
	coll *mongo.Collection
}

type mongoIndexDocument struct {
	Name      string             `bson:"name"`
	Keys      bson.Raw           `bson:"key"`
	Unique    *bool              `bson:"unique"`
	Sparse    *bool              `bson:"sparse"`
	Collation *options.Collation `bson:"collation"`
	Partial   bson.Raw           `bson:"partialFilterExpression"`
}

// NewMongoStore cria um novo mongoStore
func NewMongoStore[T any](coll *mongo.Collection) Store[T] {
	return &mongoStore[T]{
		coll: coll,
	}
}

// EnsureIndexes despacha a criação dos índices em background; os Unique são esperados por WaitIndexes.
func (s *mongoStore[T]) EnsureIndexes(defs ...*IndexDefinition) {
	dispatchIndexes(defs, s.syncIndexes)
}

// syncIndexes devolve um erro por definição, na mesma ordem: um listIndexes serve a chamada inteira.
func (s *mongoStore[T]) syncIndexes(defs []*IndexDefinition) []error {
	ctx := context.Background()
	errs := make([]error, len(defs))
	docs, err := s.listIndexDocuments(ctx)
	if err != nil {
		for i := range errs {
			errs[i] = fmt.Errorf("índices em %s: %w", s.coll.Name(), err)
		}
		return errs
	}

	existing := make(map[string]mongoIndexDocument, len(docs))
	for _, doc := range docs {
		existing[doc.Name] = doc
	}
	for i, def := range defs {
		errs[i] = s.syncIndex(ctx, existing, def)
	}
	return errs
}

func (s *mongoStore[T]) syncIndex(ctx context.Context, existing map[string]mongoIndexDocument, def *IndexDefinition) error {
	model, err := buildMongoIndexModel(def)
	if err != nil {
		return fmt.Errorf("índice em %s: %w", s.coll.Name(), err)
	}

	name := getMongoIndexName(def)
	if err = s.recreateIfChanged(ctx, existing, def, model, name); err != nil {
		return fmt.Errorf("índice %s em %s: %w", name, s.coll.Name(), err)
	}
	return nil
}

func (s *mongoStore[T]) recreateIfChanged(ctx context.Context, existing map[string]mongoIndexDocument, def *IndexDefinition, model mongo.IndexModel, name string) error {
	if spec, ok := existing[name]; ok {
		if indexMatchesDefinition(spec, def, model) {
			return nil
		}
		if err := s.coll.Indexes().DropOne(ctx, name); err != nil {
			return err
		}
	}

	_, err := s.coll.Indexes().CreateOne(ctx, model)
	if err != nil && !isIgnorableIndexConflict(err) {
		return err
	}

	doc, docErr := s.findIndexDocumentByName(ctx, name)
	if docErr != nil {
		return docErr
	}
	if doc != nil {
		existing[name] = *doc
	}
	if err != nil && (doc == nil || !indexMatchesDefinition(*doc, def, model)) {
		return err
	}
	return nil
}

func buildMongoIndexModel(def *IndexDefinition) (mongo.IndexModel, error) {
	if def == nil {
		return mongo.IndexModel{}, fmt.Errorf("definição de índice inválida")
	}

	if len(def.fields) == 0 {
		return mongo.IndexModel{}, fmt.Errorf("nenhum campo de índice fornecido")
	}

	keys := make(bson.D, len(def.fields))
	for i, f := range def.fields {
		if f.Key == "" {
			return mongo.IndexModel{}, fmt.Errorf("campo de índice inválido na posição %d", i)
		}
		keys[i] = bson.E{Key: f.Key, Value: int(f.Dir)}
	}

	opts := options.Index()
	if def.unique {
		opts.SetUnique(true)
	}
	if def.insensitive {
		opts.SetCollation(&options.Collation{
			Locale:   "en",
			Strength: 2,
		})
	}
	if def.sparse {
		opts.SetSparse(true)
	}
	if def.name != "" {
		opts.SetName(def.name)
	}
	if def.partial != nil {
		opts.SetPartialFilterExpression(sortedDoc(def.partial))
	}

	return mongo.IndexModel{Keys: keys, Options: opts}, nil
}

func getMongoIndexName(def *IndexDefinition) string {
	if def != nil && def.name != "" {
		return def.name
	}

	parts := make([]string, 0, len(def.fields)*2)
	for _, field := range def.fields {
		parts = append(parts, field.Key, fmt.Sprintf("%d", field.Dir))
	}

	return strings.Join(parts, "_")
}

func indexMatchesDefinition(spec mongoIndexDocument, def *IndexDefinition, model mongo.IndexModel) bool {
	keys, ok := model.Keys.(bson.D)
	if !ok {
		return false
	}

	rawKeys, err := bson.Marshal(keys)
	if err != nil {
		return false
	}

	if !bytes.Equal(spec.Keys, rawKeys) {
		return false
	}

	if spec.Name != getMongoIndexName(def) {
		return false
	}

	if getBoolValue(spec.Unique) != def.unique {
		return false
	}

	if getBoolValue(spec.Sparse) != def.sparse {
		return false
	}

	var expectedPartial bson.Raw
	if def.partial != nil {
		if expectedPartial, err = bson.Marshal(sortedDoc(def.partial)); err != nil {
			return false
		}
	}
	if !bytes.Equal(spec.Partial, expectedPartial) {
		return false
	}

	return collationMatches(spec.Collation, expectedIndexCollation(def))
}

// collationMatches compara só o que a lib declara: o servidor devolve a collation com todos os campos preenchidos.
func collationMatches(got, want *options.Collation) bool {
	if got == nil || want == nil {
		return got == want
	}
	return got.Locale == want.Locale && got.Strength == want.Strength
}

// sortedDoc ordena as chaves: map não tem ordem, e o filtro gravado no índice é comparado byte a byte.
func sortedDoc(v any) any {
	switch d := v.(type) {
	case map[string]any:
		out := make(bson.D, 0, len(d))
		for _, k := range slices.Sorted(maps.Keys(d)) {
			out = append(out, bson.E{Key: k, Value: sortedDoc(d[k])})
		}
		return out
	case bson.M:
		return sortedDoc(map[string]any(d))
	case []any:
		out := make([]any, len(d))
		for i, e := range d {
			out[i] = sortedDoc(e)
		}
		return out
	}
	return v
}

func expectedIndexCollation(def *IndexDefinition) *options.Collation {
	if def == nil || !def.insensitive {
		return nil
	}

	return &options.Collation{
		Locale:   "en",
		Strength: 2,
	}
}

func getBoolValue(v *bool) bool {
	return v != nil && *v
}

func (s *mongoStore[T]) findIndexDocumentByName(ctx context.Context, name string) (*mongoIndexDocument, error) {
	docs, err := s.listIndexDocuments(ctx)
	if err != nil {
		return nil, err
	}

	for _, doc := range docs {
		if doc.Name == name {
			return &doc, nil
		}
	}

	return nil, nil
}

func (s *mongoStore[T]) listIndexDocuments(ctx context.Context) ([]mongoIndexDocument, error) {
	cursor, err := s.coll.Indexes().List(ctx)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	var docs []mongoIndexDocument
	if err = cursor.All(ctx, &docs); err != nil {
		return nil, err
	}

	return docs, nil
}

func isIgnorableIndexConflict(err error) bool {
	var cmdErr mongo.CommandError
	if !errors.As(err, &cmdErr) {
		return false
	}

	return cmdErr.Name == "IndexKeySpecsConflict" || cmdErr.Name == "IndexOptionsConflict"
}

// WithTransaction executa uma transação no banco de dados
func (s *mongoStore[T]) WithTransaction(ctx context.Context, fn Transaction) (any, error) {
	wc := writeconcern.Majority()
	txnOptions := options.Transaction().SetWriteConcern(wc)

	session, err := s.coll.Database().Client().StartSession()
	if err != nil {
		return nil, err
	}
	defer session.EndSession(ctx)

	result, err := session.WithTransaction(ctx, func(sessCtx context.Context) (any, error) {
		return fn(sessCtx)
	}, txnOptions)

	return result, err
}

// FindAll recupera documentos com paginação e filtros
func (s *mongoStore[T]) FindAll(ctx context.Context, f map[string]any, opts FindOptions) ([]T, error) {
	opts.Initialize()
	if opts.SortBy == "id" {
		opts.SortBy = "_id"
	}

	// Usando o filtro fornecido ou um filtro vazio se nenhum for fornecido
	filter := s.mapToBsonD(f)
	findOpts := options.Find()

	// Configurando a paginação
	if opts.Limit > 0 {
		skip := page.Skip(opts.Page, opts.Limit)
		findOpts.SetSkip(skip)
		findOpts.SetLimit(opts.Limit)
	}

	if len(opts.Fields) > 0 {
		findOpts.SetProjection(mongoProjection(opts.Fields))
	}

	// Configurando a ordenação
	if len(opts.Sort) > 0 {
		findOpts.SetSort(mongoSort(opts.Sort))
	} else if opts.SortBy != "" {
		sortValue := 1
		if opts.OrderBy == "DESC" {
			sortValue = -1
		}
		findOpts.SetSort(bson.D{{Key: opts.SortBy, Value: sortValue}})
	}

	cursor, err := s.coll.Find(ctx, filter, findOpts)
	if err != nil {
		return nil, fmt.Errorf("erro ao buscar documentos: %w", err)
	}
	defer cursor.Close(ctx)

	var results []T
	if err = cursor.All(ctx, &results); err != nil {
		return nil, fmt.Errorf("erro ao decodificar documentos: %w", err)
	}

	return results, nil
}

// Count retorna o total de registros
func (s *mongoStore[T]) Count(ctx context.Context, f map[string]any) (*int64, error) {
	var total int64
	var err error
	// Sem filtro, a contagem exata varre a collection inteira; a estimativa lê os metadados,
	// mas o Mongo a recusa dentro de transação
	if len(f) == 0 && mongo.SessionFromContext(ctx) == nil {
		total, err = s.coll.EstimatedDocumentCount(ctx)
	} else {
		total, err = s.coll.CountDocuments(ctx, s.mapToBsonD(f))
	}
	if err != nil {
		return nil, fmt.Errorf("erro ao quantificar documentos: %w", err)
	}

	return &total, nil
}

// FindById recupera um documento pelo ID
func (s *mongoStore[T]) FindById(ctx context.Context, id any) (*T, error) {
	var result T

	filter := bson.M{"_id": id}
	err := s.coll.FindOne(ctx, filter).Decode(&result)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, fmt.Errorf("%w com id %v", ErrNotFound, id)
	}
	if err != nil {
		return nil, fmt.Errorf("erro ao buscar documento: %w", err)
	}

	return &result, nil
}

func (s *mongoStore[T]) FindOne(ctx context.Context, f map[string]any) (*T, error) {
	return s.FindOneWith(ctx, f, FindOptions{})
}

func (s *mongoStore[T]) FindOneWith(ctx context.Context, f map[string]any, opts FindOptions) (*T, error) {
	var result T

	findOpts := options.FindOne()
	if len(opts.Fields) > 0 {
		findOpts.SetProjection(mongoProjection(opts.Fields))
	}
	if len(opts.Sort) > 0 {
		findOpts.SetSort(mongoSort(opts.Sort))
	}

	err := s.coll.FindOne(ctx, f, findOpts).Decode(&result)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, fmt.Errorf("%w com filtro %v", ErrNotFound, f)
	}
	if err != nil {
		return nil, fmt.Errorf("erro ao buscar documento: %w", err)
	}

	return &result, nil
}

// Save salva um documento
func (s *mongoStore[T]) Save(ctx context.Context, e *T) (*T, error) {
	value, err := entityValue(e)
	if err != nil {
		return nil, err
	}
	if err = stamp(value, time.Now(), false, "CreatedAt", "UpdatedAt"); err != nil {
		return nil, err
	}

	if _, err = s.coll.InsertOne(ctx, e); err != nil {
		return nil, fmt.Errorf("erro ao salvar documento: %w", err)
	}

	return e, nil
}

// SaveMany salva vários documentos
func (s *mongoStore[T]) SaveMany(ctx context.Context, e []T) (*InsertManyResult, error) {
	now := time.Now()

	docs := make([]any, len(e))
	for i, doc := range e {
		value, err := entityValue(&doc)
		if err != nil {
			return nil, err
		}
		if err = stamp(value, now, false, "CreatedAt", "UpdatedAt"); err != nil {
			return nil, err
		}

		docs[i] = doc
	}

	opts := options.InsertMany()
	opts.SetOrdered(false)

	result, err := s.coll.InsertMany(ctx, docs, opts)
	if err != nil {
		if result != nil {
			return &InsertManyResult{InsertedIDs: result.InsertedIDs}, fmt.Errorf("erro ao criar documentos: %w", err)
		}
		return nil, fmt.Errorf("erro ao criar documentos: %w", err)
	}

	return &InsertManyResult{InsertedIDs: result.InsertedIDs}, nil
}

// SaveManyNotOrdered salva vários documentos de forma desordenada
func (s *mongoStore[T]) SaveManyNotOrdered(ctx context.Context, e []T) (*InsertManyResult, error) {
	now := time.Now()

	docs := make([]any, len(e))
	for i, doc := range e {
		value, err := entityValue(&doc)
		if err != nil {
			return nil, err
		}
		if err = stamp(value, now, false, "CreatedAt", "UpdatedAt"); err != nil {
			return nil, err
		}

		docs[i] = doc
	}

	result, err := s.coll.InsertMany(ctx, docs, options.InsertMany().SetOrdered(false))
	if err != nil {
		return nil, fmt.Errorf("erro ao criar documentos: %w", err)
	}

	return &InsertManyResult{InsertedIDs: result.InsertedIDs}, nil
}

// Update atualiza um documento
func (s *mongoStore[T]) Update(ctx context.Context, e *T) (*T, error) {
	value, err := entityValue(e)
	if err != nil {
		return nil, err
	}
	idField := value.FieldByName("ID")
	if !idField.IsValid() {
		return nil, fmt.Errorf("entidade sem campo ID")
	}
	if err = stamp(value, time.Now(), false, "UpdatedAt"); err != nil {
		return nil, err
	}

	filter := bson.M{"_id": idField.String()}
	update := bson.M{"$set": e}
	opts := options.FindOneAndUpdate().SetReturnDocument(options.After)

	var updated T
	err = s.coll.FindOneAndUpdate(ctx, filter, update, opts).Decode(&updated)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, fmt.Errorf("%w para atualização", ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("erro ao atualizar documento: %w", err)
	}

	return &updated, nil
}

// UpdateFields usa $set de documento, não de pipeline: num pipeline, string iniciada por $ vira
// caminho de campo.
func (s *mongoStore[T]) UpdateFields(ctx context.Context, id any, fields map[string]any) (*T, error) {
	set := bson.M{"updatedAt": time.Now()}
	maps.Copy(set, fields)

	opts := options.FindOneAndUpdate().SetReturnDocument(options.After)

	var updated T
	err := s.coll.FindOneAndUpdate(ctx, bson.M{"_id": id}, bson.M{"$set": set}, opts).Decode(&updated)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, fmt.Errorf("%w com id %v", ErrNotFound, id)
	}
	if err != nil {
		return nil, fmt.Errorf("erro ao atualizar campos do documento: %w", err)
	}

	return &updated, nil
}

// UpdateMany atualiza atributos de múltiplos documentos baseado em um filtro
func (s *mongoStore[T]) UpdateMany(ctx context.Context, fd []EntityFieldsToUpdate) (*BulkWriteResult, error) {
	if len(fd) == 0 {
		return nil, fmt.Errorf("nenhum update fornecido")
	}

	now := time.Now()
	operations := make([]mongo.WriteModel, len(fd))

	for i, fb := range fd {
		if len(fb.Filter) == 0 {
			return nil, fmt.Errorf("filtro é obrigatório para update %d", i)
		}

		// Constrói o filtro dinamicamente
		filter := bson.M{}
		maps.Copy(filter, fb.Filter)

		// Constrói o $set com os campos fornecidos
		setFields := bson.M{
			"updatedAt": now,
		}

		// Adiciona todos os campos do map
		maps.Copy(setFields, fb.Fields)

		// $set de documento, não de pipeline: num pipeline, string iniciada por $ vira caminho de campo.
		operations[i] = mongo.NewUpdateManyModel().
			SetFilter(filter).
			SetUpdate(bson.M{"$set": setFields}).
			SetUpsert(false)
	}

	result, err := s.coll.BulkWrite(ctx, operations)
	if err != nil {
		return nil, fmt.Errorf("erro ao atualizar documentos: %w", err)
	}

	return &BulkWriteResult{
		InsertedCount: result.InsertedCount,
		MatchedCount:  result.MatchedCount,
		ModifiedCount: result.ModifiedCount,
		DeletedCount:  result.DeletedCount,
		UpsertedCount: result.UpsertedCount,
		UpsertedIDs:   result.UpsertedIDs,
	}, nil
}

func (s *mongoStore[T]) Upsert(ctx context.Context, e *T, f []StoreUpsertFilter) (*UpdateResult, error) {
	value, err := entityValue(e)
	if err != nil {
		return nil, err
	}
	if err = stamp(value, time.Now(), true, "CreatedAt", "UpdatedAt"); err != nil {
		return nil, err
	}

	var id string
	if fieldValue := value.FieldByName("ID"); fieldValue.IsValid() {
		id = fieldValue.String()
	}

	if len(f) == 0 {
		f = []StoreUpsertFilter{
			{
				UpsertFieldKey: "ID",
				UpsertBsonKey:  "_id",
			},
		}
	}

	filter, err := s.convertStoreUpsertFilterToBsonD(value, f)
	if err != nil {
		return nil, err
	}

	update := bson.M{
		"$set":         s.normalizeDocForUpsert(e),
		"$setOnInsert": bson.M{"_id": id},
	}

	result, err := s.coll.UpdateOne(ctx, filter, update, options.UpdateOne().SetUpsert(true))
	if err != nil {
		return nil, fmt.Errorf("erro ao atualizar documento: %w", err)
	}

	return &UpdateResult{
		MatchedCount:  result.MatchedCount,
		ModifiedCount: result.ModifiedCount,
		UpsertedCount: result.UpsertedCount,
		UpsertedID:    result.UpsertedID,
	}, nil
}

func (s *mongoStore[T]) UpsertMany(ctx context.Context, e []T, f []StoreUpsertFilter) (*BulkWriteResult, error) {
	now := time.Now()
	operations := make([]mongo.WriteModel, len(e))

	for i, doc := range e {
		value, err := entityValue(&doc)
		if err != nil {
			return nil, err
		}
		if err = stamp(value, now, true, "CreatedAt", "UpdatedAt"); err != nil {
			return nil, err
		}

		fieldValue := value.FieldByName("ID")
		if !fieldValue.IsValid() {
			return nil, fmt.Errorf("invalid id from %d", i)
		}
		id := fieldValue.String()

		if len(f) == 0 {
			f = []StoreUpsertFilter{
				{
					UpsertFieldKey: "ID",
					UpsertBsonKey:  "_id",
				},
			}
		}

		filter, err := s.convertStoreUpsertFilterToBsonD(value, f)
		if err != nil {
			return nil, err
		}

		update := bson.M{
			"$set":         s.normalizeDocForUpsert(doc),
			"$setOnInsert": bson.M{"_id": id},
		}

		operations[i] = mongo.NewUpdateOneModel().
			SetFilter(filter).
			SetUpdate(update).
			SetUpsert(true)
	}

	result, err := s.coll.BulkWrite(ctx, operations)
	if err != nil {
		return nil, fmt.Errorf("erro ao atualizar documentos: %w", err)
	}

	return &BulkWriteResult{
		InsertedCount: result.InsertedCount,
		MatchedCount:  result.MatchedCount,
		ModifiedCount: result.ModifiedCount,
		DeletedCount:  result.DeletedCount,
		UpsertedCount: result.UpsertedCount,
		UpsertedIDs:   result.UpsertedIDs,
	}, nil
}

// Delete exclui um documento
func (s *mongoStore[T]) Delete(ctx context.Context, id any) error {
	result, err := s.coll.DeleteOne(ctx, bson.M{"_id": id})
	if err != nil {
		return fmt.Errorf("erro ao deletar documento: %w", err)
	}

	if result.DeletedCount == 0 {
		return fmt.Errorf("nenhum documento encontrado com id %s", id)
	}

	return nil
}

func (s *mongoStore[T]) DeleteOne(ctx context.Context, f map[string]any) error {
	if f == nil || len(f) == 0 {
		return fmt.Errorf("filtro não pode ser nulo ou vazio")
	}

	result, err := s.coll.DeleteOne(ctx, f)
	if err != nil {
		return fmt.Errorf("erro ao deletar documento: %w", err)
	}

	if result.DeletedCount == 0 {
		return fmt.Errorf("nenhum documento encontrado com filtro %v", f)
	}

	return nil
}

func (s *mongoStore[T]) DeleteMany(ctx context.Context, f map[string]any) (*DeleteResult, error) {
	if f == nil {
		return nil, fmt.Errorf("filtro não pode ser nulo")
	}

	filter := s.mapToBsonD(f)
	result, err := s.coll.DeleteMany(ctx, filter)
	if err != nil {
		return nil, fmt.Errorf("erro ao deletar documentos: %w", err)
	}

	return &DeleteResult{result.DeletedCount}, nil
}

// Has verifica se um documento existe
func (s *mongoStore[T]) Has(ctx context.Context, id any) bool {
	res, err := s.coll.Find(ctx, bson.M{"_id": id}, options.Find().SetLimit(1))
	if err != nil {
		return false
	}

	return res.RemainingBatchLength() == 1
}

func mongoProjection(fields []string) bson.D {
	projection := make(bson.D, len(fields))
	for i, f := range fields {
		if key, ok := strings.CutPrefix(f, "-"); ok {
			projection[i] = bson.E{Key: key, Value: 0}
		} else {
			projection[i] = bson.E{Key: f, Value: 1}
		}
	}
	return projection
}

func mongoSort(fields []SortField) bson.D {
	sort := make(bson.D, len(fields))
	for i, f := range fields {
		key, dir := f.Key, 1
		if key == "id" {
			key = "_id"
		}
		if f.Desc {
			dir = -1
		}
		sort[i] = bson.E{Key: key, Value: dir}
	}
	return sort
}

// MapToBsonD converte um mapa genérico para bson.D
func (s *mongoStore[T]) mapToBsonD(m map[string]any) bson.D {
	bsonD := bson.D{}
	for key, value := range m {
		bsonD = append(bsonD, bson.E{Key: key, Value: value})
	}

	return bsonD
}

func (s *mongoStore[T]) normalizeDocForUpsert(doc any) bson.M {
	data, err := bson.Marshal(doc)
	if err != nil {
		return nil
	}

	var normalized bson.M
	if err = bson.Unmarshal(data, &normalized); err != nil {
		return nil
	}

	delete(normalized, "_id")

	return normalized
}

func getFieldValue(key string, value reflect.Value) (any, error) {
	for k := range strings.SplitSeq(key, ".") {
		for value.Kind() == reflect.Pointer && !value.IsNil() {
			value = value.Elem()
		}
		if value.Kind() != reflect.Struct {
			return nil, fmt.Errorf("invalid value")
		}
		value = value.FieldByName(k)
		if !value.IsValid() {
			return nil, fmt.Errorf("invalid value")
		}
	}
	return value.Interface(), nil
}

func (s *mongoStore[T]) convertStoreUpsertFilterToBsonD(value reflect.Value, filters []StoreUpsertFilter) (bson.D, error) {
	var bsonD bson.D
	for _, filter := range filters {
		fieldValue, err := getFieldValue(filter.UpsertFieldKey, value)
		if err != nil {
			return nil, fmt.Errorf("invalid upsert field name from %s", filter.UpsertFieldKey)
		}

		bsonD = append(bsonD, bson.E{
			Key:   filter.UpsertBsonKey,
			Value: fieldValue,
		})
	}

	return bsonD, nil
}
