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

      records_by_type = records.group_by { |r| r.send(foreign_type) }

      records_by_type.each do |type_name, typed_records|
        next if type_name.nil?

        begin
          klass = type_name.constantize
        rescue ActiveRecord::StatementInvalid, NameError
          # Unknown type or invalid table, skip
          next
        end

        foreign_keys = typed_records.map { |r| r.send(foreign_key) }.compact.uniq
        next if foreign_keys.empty?

        foreign_keys.each_slice(batch_size) do |fk_batch|
          associated = klass.where(klass.primary_key => fk_batch).to_a
          new_records = associated.reject { |r| seen?(r) }
          new_records.each { |r| mark_seen(r) }

          yield new_records if new_records.any?

          traverse_batch_associations(new_records, nested_deps, batch_size, &block) if nested_deps.any?
        end
      end
    end

    def traverse_regular_belongs_to(records, reflection, nested_deps, batch_size, &block)
      foreign_keys = records.map { |r| r.send(reflection.foreign_key) }.compact.uniq
      return if foreign_keys.empty?

      klass = reflection.klass
      foreign_keys.each_slice(batch_size) do |fk_batch|
        associated = klass.where(klass.primary_key => fk_batch).to_a
        new_records = associated.reject { |r| seen?(r) }
        new_records.each { |r| mark_seen(r) }

        yield new_records if new_records.any?

        traverse_batch_associations(new_records, nested_deps, batch_size, &block) if nested_deps.any?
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
      parent_ids = records.map { |r| r.send(r.class.primary_key) }.compact.uniq
      return if parent_ids.empty?

      klass = reflection.klass
      fk = reflection.foreign_key

      associated = klass.where(fk => parent_ids).to_a
      new_records = associated.reject { |r| seen?(r) }
      new_records.each { |r| mark_seen(r) }

      yield new_records if new_records.any?

      traverse_batch_associations(new_records, nested_deps, batch_size, &block) if nested_deps.any?
    end

    def traverse_has_one_through(records, reflection, nested_deps, batch_size, &block)
      through_reflection = reflection.through_reflection
      source_reflection = reflection.source_reflection
      return unless through_reflection && source_reflection
      return if through_reflection.options[:polymorphic] || source_reflection.options[:polymorphic]

      parent_ids = records.map { |r| r.send(r.class.primary_key) }.compact.uniq
      through_class = through_reflection.klass
      through_fk = through_reflection.foreign_key

      through_records = through_class.where(through_fk => parent_ids).to_a
      new_through = through_records.reject { |r| seen?(r) }
      new_through.each { |r| mark_seen(r) }
      yield new_through if new_through.any?

      return if through_records.empty?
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
      parent_ids = records.map { |r| r.send(r.class.primary_key) }.compact.uniq
      return if parent_ids.empty?

      klass = reflection.klass
      fk = reflection.foreign_key

      batch_find(klass.where(fk => parent_ids), batch_size) do |batch|
        new_records = batch.reject { |r| seen?(r) }
        new_records.each { |r| mark_seen(r) }

        yield new_records if new_records.any?

        traverse_batch_associations(new_records, nested_deps, batch_size, &block) if nested_deps.any?
      end
    end

    def traverse_has_many_through(records, reflection, nested_deps, batch_size, &block)
      through_reflection = reflection.through_reflection
      source_reflection = reflection.source_reflection
      return unless through_reflection && source_reflection
      return if through_reflection.options[:polymorphic]
      return if source_reflection.options[:polymorphic]

      parent_ids = records.map { |r| r.send(r.class.primary_key) }.compact.uniq
      return if parent_ids.empty?

      through_class = through_reflection.klass
      through_fk = through_reflection.foreign_key

      batch_find(through_class.where(through_fk => parent_ids), batch_size) do |through_batch|
        new_through = through_batch.reject { |r| seen?(r) }
        new_through.each { |r| mark_seen(r) }
        yield new_through if new_through.any?

        load_source_records(through_batch, source_reflection, nested_deps, batch_size, &block)
      end
    end

    def load_source_records(through_records, source_reflection, nested_deps, batch_size, &block)
      return if source_reflection.options[:polymorphic]

      source_class = source_reflection.klass

      if source_reflection.belongs_to?
        source_ids = through_records.map { |tr| tr.send(source_reflection.foreign_key) }.compact.uniq
        return if source_ids.empty?

        source_ids.each_slice(batch_size) do |id_batch|
          source_records = source_class.where(source_class.primary_key => id_batch).to_a
          new_records = source_records.reject { |r| seen?(r) }
          new_records.each { |r| mark_seen(r) }

          yield new_records if new_records.any?

          traverse_batch_associations(new_records, nested_deps, batch_size, &block) if nested_deps.any?
        end
      else
        through_ids = through_records.map { |tr| tr.send(tr.class.primary_key) }.compact.uniq
        return if through_ids.empty?

        batch_find(source_class.where(source_reflection.foreign_key => through_ids), batch_size) do |batch|
          new_records = batch.reject { |r| seen?(r) }
          new_records.each { |r| mark_seen(r) }

          yield new_records if new_records.any?

          traverse_batch_associations(new_records, nested_deps, batch_size, &block) if nested_deps.any?
        end
      end
    end

    def traverse_habtm(records, reflection, nested_deps, batch_size, &block)
      join_table = reflection.join_table
      foreign_key = reflection.foreign_key
      association_foreign_key = reflection.association_foreign_key

      parent_ids = records.map { |r| r.send(r.class.primary_key) }.compact.uniq
      return if parent_ids.empty?

      klass = reflection.klass
      connection = klass.connection

      parent_ids.each_slice(batch_size) do |id_batch|
        sql = ActiveRecord::Base.sanitize_sql_array([
          "SELECT #{connection.quote_column_name(foreign_key)}, #{connection.quote_column_name(association_foreign_key)} " \
          "FROM #{connection.quote_table_name(join_table)} " \
          "WHERE #{connection.quote_column_name(foreign_key)} IN (?)",
          id_batch
        ])
        join_rows = connection.select_all(sql).to_a

        join_records = join_rows.map do |row|
          record_id = row[foreign_key.to_s]
          assoc_id = row[association_foreign_key.to_s]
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
        end.compact

        yield join_records if join_records.any?

        assoc_ids = join_rows.map { |row| row[association_foreign_key.to_s] }.compact.uniq
        batch_find(klass.where(klass.primary_key => assoc_ids), batch_size) do |batch|
          new_records = batch.reject { |r| seen?(r) }
          new_records.each { |r| mark_seen(r) }

          yield new_records if new_records.any?

          traverse_batch_associations(new_records, nested_deps, batch_size, &block) if nested_deps.any?
        end
      end
    end

    def batch_find(relation, batch_size, &block)
      klass = relation.klass
      primary_key = klass.primary_key

      if primary_key.present? && klass.column_names.include?(primary_key.to_s)
        relation.find_in_batches(batch_size: batch_size, &block)
      else
        offset = 0
        loop do
          batch = relation.limit(batch_size).offset(offset).to_a
          break if batch.empty?
          yield batch
          break if batch.size < batch_size
          offset += batch_size
        end
      end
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
