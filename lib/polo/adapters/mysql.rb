module Polo
  module Adapters
    class MySQL
      def on_duplicate_key_update(inserts, records)
        insert_and_record = inserts.zip(records)
        insert_and_record = inserts.zip(records)
        insert_and_record.map do |insert, record|
          # Polo calls record.attributes here - this includes so called "virtual attributes", which are
          # attributes defined on the model without backing in the database. This causes the resulting SQL
          # to be invalid since it references columns that do not exist.
          attrs = record.is_a?(Hash) ? record.fetch(:values) : record.class.column_names
          keys = attrs.try(:keys) || attrs
          values_syntax = keys.map do |key|
            "`#{key}` = VALUES(`#{key}`)"
          end
    
          on_dup_syntax = "ON DUPLICATE KEY UPDATE #{values_syntax.join(', ')}"    
          insert.gsub!(/;$/, '')

          "#{insert} #{on_dup_syntax}"
        end
      end

      def ignore_transform(inserts, records)
        inserts.map do |insert|
          insert.gsub("INSERT", "INSERT IGNORE")
        end
      end
    end
  end
end
