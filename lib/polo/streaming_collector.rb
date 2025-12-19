module Polo
  class StreamingCollector
    BATCH_SIZE = 1000

    def initialize(base_class, ids, dependency_tree, seen_records)
      @base_class = base_class
      @ids = Array(ids)
      @dependency_tree = normalize_dependency_tree(dependency_tree)
      @seen_records = seen_records
    end

    def collect_stream(batch_size: BATCH_SIZE, &block)
      @ids.each_slice(batch_size) do |id_batch|
        records = @base_class.where(@base_class.primary_key => id_batch).to_a
        new_records = records.reject { |r| seen?(r) }
        new_records.each { |r| mark_seen(r) }

        yield new_records if new_records.any?

        traverse_batch_associations(new_records, @dependency_tree, batch_size, &block)
      end
    end

    private

    def normalize_dependency_tree(deps)
      case deps
      when Symbol, String
        { deps.to_sym => {} }
      when Array
        deps.each_with_object({}) do |dep, hash|
          hash.merge!(normalize_dependency_tree(dep))
        end
      when Hash
        deps.each_with_object({}) do |(key, value), hash|
          hash[key.to_sym] = normalize_dependency_tree(value)
        end
      else
        {}
      end
    end

    def traverse_batch_associations(records, dependencies, batch_size, &block)
      return if records.empty?

      dependencies.each do |assoc_name, nested_deps|
        reflection = records.first.class.reflect_on_association(assoc_name)
        next unless reflection

        case reflection.macro
        when :belongs_to
          traverse_belongs_to(records, reflection, nested_deps, batch_size, &block)
        when :has_one
          traverse_has_one(records, reflection, nested_deps, batch_size, &block)
        when :has_many
          traverse_has_many(records, reflection, nested_deps, batch_size, &block)
        when :has_and_belongs_to_many
          traverse_habtm(records, reflection, nested_deps, batch_size, &block)
        end
      end
    end

    def traverse_belongs_to(records, reflection, nested_deps, batch_size, &block)
      if reflection.polymorphic?
        traverse_polymorphic_belongs_to(records, reflection, nested_deps, batch_size, &block)
      else
        traverse_regular_belongs_to(records, reflection, nested_deps, batch_size, &block)
      end
    end

    def traverse_polymorphic_belongs_to(records, reflection, nested_deps, batch_size, &block)
      foreign_key = reflection.foreign_key
      foreign_type = reflection.foreign_type

      records.group_by { |r| r.send(foreign_type) }.each do |type_name, typed_records|
        next if type_name.nil?

        klass = type_name.constantize rescue next

        foreign_keys = typed_records.map { |r| r.send(foreign_key) }.compact.uniq
        next if foreign_keys.empty?

        foreign_keys.each_slice(batch_size) do |fk_batch|
          associated = klass.where(klass.primary_key => fk_batch).to_a
          emit_and_traverse(associated, nested_deps, batch_size, &block)
        end
      end
    end

    def traverse_regular_belongs_to(records, reflection, nested_deps, batch_size, &block)
      foreign_keys = records.map { |r| r.send(reflection.foreign_key) }.compact.uniq
      return if foreign_keys.empty?

      klass = reflection.klass
      foreign_keys.each_slice(batch_size) do |fk_batch|
        associated = klass.where(klass.primary_key => fk_batch).to_a
        emit_and_traverse(associated, nested_deps, batch_size, &block)
      end
    end

    def traverse_has_one(records, reflection, nested_deps, batch_size, &block)
      if reflection.through_reflection
        traverse_has_one_through(records, reflection, nested_deps, batch_size, &block)
      else
        traverse_has_one_direct(records, reflection, nested_deps, batch_size, &block)
      end
    end

    def traverse_has_one_direct(records, reflection, nested_deps, batch_size, &block)
      parent_ids = primary_keys(records)
      return if parent_ids.empty?

      associated = reflection.klass.where(reflection.foreign_key => parent_ids).to_a
      emit_and_traverse(associated, nested_deps, batch_size, &block)
    end

    def traverse_has_one_through(records, reflection, nested_deps, batch_size, &block)
      through_reflection = reflection.through_reflection
      source_reflection = reflection.source_reflection
      return unless through_reflection && source_reflection

      if through_reflection.macro == :has_and_belongs_to_many
        return traverse_habtm_then_source(records, through_reflection, source_reflection, nested_deps, batch_size, &block)
      end

      if through_reflection.through_reflection?
        traverse_method = through_reflection.macro == :has_many ? :traverse_has_many_through : :traverse_has_one_through
        expected_class = through_reflection.klass
        return send(traverse_method, records, through_reflection, {}, batch_size) do |through_batch|
          next unless through_batch.first.is_a?(ActiveRecord::Base)
          next unless through_batch.first.is_a?(expected_class)
          load_source_records(through_batch, source_reflection, nested_deps, batch_size, &block)
        end
      end

      through_records = load_through_records(records, through_reflection)
      return if through_records.empty?

      new_through = through_records.reject { |r| seen?(r) }
      new_through.each { |r| mark_seen(r) }
      yield new_through if new_through.any?

      load_source_records(through_records, source_reflection, nested_deps, batch_size, &block)
    end

    def traverse_has_many(records, reflection, nested_deps, batch_size, &block)
      if reflection.through_reflection
        traverse_has_many_through(records, reflection, nested_deps, batch_size, &block)
      else
        traverse_has_many_direct(records, reflection, nested_deps, batch_size, &block)
      end
    end

    def traverse_has_many_direct(records, reflection, nested_deps, batch_size, &block)
      parent_ids = primary_keys(records)
      return if parent_ids.empty?

      batch_find(reflection.klass.where(reflection.foreign_key => parent_ids), batch_size) do |batch|
        emit_and_traverse(batch, nested_deps, batch_size, &block)
      end
    end

    def traverse_has_many_through(records, reflection, nested_deps, batch_size, &block)
      through_reflection = reflection.through_reflection
      source_reflection = reflection.source_reflection
      return unless through_reflection && source_reflection

      if through_reflection.macro == :has_and_belongs_to_many
        return traverse_habtm_then_source(records, through_reflection, source_reflection, nested_deps, batch_size, &block)
      end

      if through_reflection.through_reflection?
        expected_class = through_reflection.klass
        return traverse_has_many_through(records, through_reflection, {}, batch_size) do |through_batch|
          next unless through_batch.first.is_a?(ActiveRecord::Base)
          next unless through_batch.first.is_a?(expected_class)
          load_source_records(through_batch, source_reflection, nested_deps, batch_size, &block)
        end
      end

      through_class = through_reflection.klass
      relation = if through_reflection.belongs_to?
        through_ids = records.map { |r| r.send(through_reflection.foreign_key) }.compact.uniq
        return if through_ids.empty?
        through_class.where(through_class.primary_key => through_ids)
      else
        parent_ids = primary_keys(records)
        return if parent_ids.empty?
        through_class.where(through_reflection.foreign_key => parent_ids)
      end

      batch_find(relation, batch_size) do |through_batch|
        new_through = through_batch.reject { |r| seen?(r) }
        new_through.each { |r| mark_seen(r) }
        yield new_through if new_through.any?

        load_source_records(through_batch, source_reflection, nested_deps, batch_size, &block)
      end
    end

    def traverse_habtm_then_source(records, through_reflection, source_reflection, nested_deps, batch_size, &block)
      traverse_habtm(records, through_reflection, {}, batch_size) do |through_batch|
        next unless through_batch.first.is_a?(ActiveRecord::Base)
        load_source_records(through_batch, source_reflection, nested_deps, batch_size, &block)
      end
    end

    def load_through_records(records, through_reflection)
      through_class = through_reflection.klass

      if through_reflection.belongs_to?
        through_ids = records.map { |r| r.send(through_reflection.foreign_key) }.compact.uniq
        return [] if through_ids.empty?
        through_class.where(through_class.primary_key => through_ids).to_a
      else
        parent_ids = primary_keys(records)
        return [] if parent_ids.empty?
        through_class.where(through_reflection.foreign_key => parent_ids).to_a
      end
    end

    def load_source_records(through_records, source_reflection, nested_deps, batch_size, &block)
      if source_reflection.macro == :has_and_belongs_to_many
        return load_habtm_source_records(through_records, source_reflection, nested_deps, batch_size, &block)
      end

      if source_reflection.options[:polymorphic]
        return load_polymorphic_source_records(through_records, source_reflection, nested_deps, batch_size, &block)
      end

      if source_reflection.through_reflection?
        traverse_method = source_reflection.macro == :has_many ? :traverse_has_many_through : :traverse_has_one_through
        return send(traverse_method, through_records, source_reflection, nested_deps, batch_size, &block)
      end

      source_class = source_reflection.klass

      if source_reflection.belongs_to?
        source_ids = through_records.map { |tr| tr.send(source_reflection.foreign_key) }.compact.uniq
        return if source_ids.empty?

        source_ids.each_slice(batch_size) do |id_batch|
          source_records = source_class.where(source_class.primary_key => id_batch).to_a
          emit_and_traverse(source_records, nested_deps, batch_size, &block)
        end
      else
        through_ids = primary_keys(through_records)
        return if through_ids.empty?

        batch_find(source_class.where(source_reflection.foreign_key => through_ids), batch_size) do |batch|
          emit_and_traverse(batch, nested_deps, batch_size, &block)
        end
      end
    end

    def load_polymorphic_source_records(through_records, source_reflection, nested_deps, batch_size, &block)
      foreign_key = source_reflection.foreign_key
      foreign_type = source_reflection.foreign_type

      through_records.group_by { |r| r.send(foreign_type) }.each do |type_name, typed_records|
        next if type_name.nil?
        klass = type_name.constantize rescue next

        source_ids = typed_records.map { |r| r.send(foreign_key) }.compact.uniq
        next if source_ids.empty?

        source_ids.each_slice(batch_size) do |id_batch|
          source_records = klass.where(klass.primary_key => id_batch).to_a
          emit_and_traverse(source_records, nested_deps, batch_size, &block)
        end
      end
    end

    def load_habtm_source_records(through_records, source_reflection, nested_deps, batch_size, &block)
      through_ids = primary_keys(through_records)
      return if through_ids.empty?

      process_habtm_join_table(
        through_ids,
        source_reflection.join_table,
        source_reflection.foreign_key,
        source_reflection.association_foreign_key,
        source_reflection.klass,
        nested_deps,
        batch_size,
        &block
      )
    end

    def traverse_habtm(records, reflection, nested_deps, batch_size, &block)
      parent_ids = primary_keys(records)
      return if parent_ids.empty?

      process_habtm_join_table(
        parent_ids,
        reflection.join_table,
        reflection.foreign_key,
        reflection.association_foreign_key,
        reflection.klass,
        nested_deps,
        batch_size,
        &block
      )
    end

    def process_habtm_join_table(source_ids, join_table, foreign_key, association_foreign_key, klass, nested_deps, batch_size, &block)
      connection = klass.connection

      source_ids.each_slice(batch_size) do |id_batch|
        join_rows = query_join_table(connection, join_table, foreign_key, association_foreign_key, id_batch)

        join_records = build_join_records(join_rows, join_table, foreign_key, association_foreign_key)
        yield join_records if join_records.any?

        assoc_ids = join_rows.map { |row| row[association_foreign_key.to_s] }.compact.uniq
        next if assoc_ids.empty?

        batch_find(klass.where(klass.primary_key => assoc_ids), batch_size) do |batch|
          emit_and_traverse(batch, nested_deps, batch_size, &block)
        end
      end
    end

    def query_join_table(connection, join_table, foreign_key, association_foreign_key, id_batch)
      sql = ActiveRecord::Base.sanitize_sql_array([
        "SELECT #{connection.quote_column_name(foreign_key)}, #{connection.quote_column_name(association_foreign_key)} " \
        "FROM #{connection.quote_table_name(join_table)} " \
        "WHERE #{connection.quote_column_name(foreign_key)} IN (?)",
        id_batch
      ])
      connection.select_all(sql).to_a
    end

    def build_join_records(join_rows, join_table, foreign_key, association_foreign_key)
      join_rows.filter_map do |row|
        record_id = row[foreign_key.to_s]
        assoc_id = row[association_foreign_key.to_s]

        next if record_id.nil? || assoc_id.nil?

        join_key = "#{join_table}_#{record_id}_#{assoc_id}"

        next if @seen_records[join_key]
        @seen_records[join_key] = true

        {
          table_name: join_table,
          values: {
            foreign_key => record_id,
            association_foreign_key => assoc_id
          }
        }
      end
    end

    def batch_find(relation, batch_size, &block)
      if can_use_find_in_batches?(relation.klass)
        relation.find_in_batches(batch_size: batch_size, &block)
      else
        offset_based_batch_find(relation, batch_size, &block)
      end
    end

    # Check if we can safely use find_in_batches by verifying the primary key
    def can_use_find_in_batches?(klass)
      @find_in_batches_cache ||= {}
      return @find_in_batches_cache[klass] if @find_in_batches_cache.key?(klass)

      @find_in_batches_cache[klass] = check_primary_key_exists?(klass)
    end

    def check_primary_key_exists?(klass)
      primary_key = klass.primary_key
      return false if primary_key.blank?

      # Query the database schema to verify the column exists
      connection = klass.connection
      actual_columns = connection.columns(klass.table_name).map(&:name)
      actual_columns.include?(primary_key.to_s)
    end

    def offset_based_batch_find(relation, batch_size, &block)
      offset = 0
      loop do
        batch = relation.limit(batch_size).offset(offset).to_a
        break if batch.empty?
        yield batch
        break if batch.size < batch_size
        offset += batch_size
      end
    end

    def primary_keys(records)
      records.map { |r| r.send(r.class.primary_key) }.compact.uniq
    end

    def emit_and_traverse(records, nested_deps, batch_size, &block)
      new_records = records.reject { |r| seen?(r) }
      new_records.each { |r| mark_seen(r) }
      yield new_records if new_records.any?
      traverse_batch_associations(new_records, nested_deps, batch_size, &block) if nested_deps.any?
    end

    def record_key(record)
      pk = record.class.primary_key
      "#{record.class.name}_#{record.send(pk)}"
    end

    def seen?(record)
      @seen_records[record_key(record)]
    end

    def mark_seen(record)
      @seen_records[record_key(record)] = true
    end
  end
end
