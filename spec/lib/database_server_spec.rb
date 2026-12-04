# frozen_string_literal: true

require "spec_helper"

module Switchman
  describe DatabaseServer do
    describe "#create_new_shard" do
      include RSpecHelper

      def maybe_activate(shard, &block)
        shard&.activate(&block)
        yield unless shard
      end

      def create_shard(server)
        new_shard = server.create_new_shard
        expect(new_shard).not_to be_new_record
        expect(new_shard.name).to match(/shard_\d+/)
        # They should share a connection pool
        if server == Shard.default.database_server
          expect(User.connection_pool).to eq(new_shard.activate { User.connection_pool })
          expect(User.connection_pool).to eq Shard.connection_pool
        else
          expect(User.connection_pool).not_to eq(new_shard.activate { User.connection_pool })
        end
        # The tables should be created, ready to use
        new_shard.activate do
          a = User.create!
          expect(a).not_to be_new_record
        end
      ensure
        if new_shard
          new_shard.drop_database
          new_shard.destroy
        end
      end

      let(:exception_class) { Class.new(Exception) } # rubocop:disable Lint/InheritException

      it "is able to create a new shard from a db server that doesn't have any shards" do
        # So, it's really the same server, but we want separate connections
        db = DatabaseServer.create(Shard.default.database_server.config)
        begin
          create_shard(db)
        ensure
          db.destroy
        end
      end

      context "without transactional tests" do
        self.use_transactional_tests = false

        it "leaves no shard record or schema behind when migrations fail" do
          db = DatabaseServer.create(Shard.default.database_server.config)
          name = "failed_migration_shard"
          context = instance_double(::ActiveRecord::MigrationContext)
          allow(::ActiveRecord::MigrationContext).to receive(:new).and_return(context)
          allow(context).to receive(:migrate) do
            ::ActiveRecord::Base.connection.execute("CREATE TABLE half_migrated (id int)")
            raise "migration failed"
          end
          begin
            expect { db.create_new_shard(name:) }.to raise_error("migration failed")
            expect(Shard.where(name:)).not_to exist
            expect(Shard.connection.select_value("SELECT 1 FROM pg_namespace WHERE nspname='#{name}'")).to be_nil
          ensure
            Shard.connection.execute("DROP SCHEMA IF EXISTS #{name} CASCADE")
            Shard.where(name:).delete_all
            db.destroy
          end
        end
      end

      it "does not use a temp name" do
        db = DatabaseServer.create(Shard.default.database_server.config)
        expect(Shard).to receive(:create!) do |hash|
          expect(hash[:name]).to eq "new_shard"
          expect(hash[:database_server_id]).to eq db.id
          expect(hash[:id]).not_to be_nil
          raise exception_class
        end
        expect { db.create_new_shard(name: "new_shard") }.to raise_error(exception_class)
      end
    end

    describe "#config" do
      it "returns subenvs" do
        base_config = { database: "db",
                        secondary: [nil, { database: "secondary" }],
                        deploy: { username: "deploy" } }
        ds = DatabaseServer.new(nil, base_config)
        expect(ds.config).to eq base_config
        expect(ds.config(:secondary)).to eq [{ database: "db", deploy: base_config[:deploy] },
                                             { database: "secondary", deploy: base_config[:deploy] }]
        expect(ds.config(:deploy)).to eq({ database: "db",
                                           username: "deploy",
                                           secondary: base_config[:secondary],
                                           deploy: base_config[:deploy] })
      end
    end

    describe "guarding" do
      include RSpecHelper

      it "overrides GuardRail.environment when explicitly set" do
        ds = Shard.default.database_server
        ds.guard!
        expect(::ActiveRecord::Base.current_role).to eq :secondary
        expect(Shard.current_role).to eq :secondary
        ds.unguard do
          expect(::ActiveRecord::Base.current_role).to eq :primary
          # Ensure it also applies to different connection classes
          expect(Shard.current_role).to eq :primary
        end
        expect(::ActiveRecord::Base.current_role).to eq :secondary
        ::GuardRail.activate(:secondary) do
          expect(::ActiveRecord::Base.current_role).to eq :secondary
          ds.unguard do
            expect(::ActiveRecord::Base.current_role).to eq :secondary
          end
          expect(::ActiveRecord::Base.current_role).to eq :secondary
        end
        expect(::ActiveRecord::Base.current_role).to eq :secondary
      ensure
        ds.unguard!
      end

      it "works regardless of the current active shard" do
        ds = Shard.default.database_server
        ds.guard!
        expect(::ActiveRecord::Base.current_role).to eq :secondary
        expect(Shard.current_role).to eq :secondary
        @shard2.activate do
          ds.unguard do
            Shard.default.activate do
              expect(::ActiveRecord::Base.current_role).to eq :primary
              # Ensure it also applies to different connection classes
              expect(Shard.current_role).to eq :primary
            end
          end
        end
      ensure
        ds.unguard!
      end

      it "overrides GuardRail.environment cross-thread" do
        ds = Shard.default.database_server
        config = ds.config.dup
        config[:prefer_secondary] = true
        allow(ds).to receive(:config).and_return(config)

        thr = Thread.new do
          expect(::ActiveRecord::Base.current_role).to eq :secondary
        end
        thr.join
      end
    end

    describe "#cache_store" do
      before do
        @db = DatabaseServer.new
        @default_store = ::ActiveSupport::Cache.lookup_store(:null_store)
        @db_store = ::ActiveSupport::Cache.lookup_store(:memory_store)
        @original_map = Switchman.config[:cache_map]
        Switchman.config[:cache_map] = { ::Rails.env => @default_store, @db.id => @db_store }
      end

      after do
        Switchman.config[:cache_map] = @original_map
      end

      it "prefers the cache specific to the database" do
        expect(@db.cache_store.object_id).to eq @db_store.object_id
      end

      it "fallbacks to Rails.cache_without_sharding if no specific cache" do
        Switchman.config[:cache_map].delete(@db.id)
        expect(@db.cache_store.object_id).to eq @default_store.object_id
      end
    end

    describe ".server_for_new_shard" do
      let(:db1) { DatabaseServer.new("1", adapter: "postgresql") }
      let(:db2) { DatabaseServer.new("2", open: true, adapter: "postgresql") }

      it "returns the default server if that's the only one around" do
        allow(DatabaseServer).to receive(:database_servers).and_return({ "1": db1 })
        allow(DatabaseServer).to receive(:find).with(nil).and_return(db1)
        expect(DatabaseServer.server_for_new_shard).to eq db1
      end

      it "returns on open server" do
        allow(DatabaseServer).to receive(:database_servers).and_return({ "1": db1 })
        db1.config[:open] = true
        expect(DatabaseServer.server_for_new_shard).to eq db1
      end

      it "returns another server if it's the only one open" do
        allow(DatabaseServer).to receive(:database_servers).and_return({ "1": db1, "2": db2 })
        4.times { expect(DatabaseServer.server_for_new_shard).to eq db2 }
        db2.config.delete(:open)
        db1.config[:open] = true
        4.times { expect(DatabaseServer.server_for_new_shard).to eq db1 }
      end

      it "returns multiple open servers" do
        allow(DatabaseServer).to receive(:database_servers).and_return({ "1": db1, "2": db2 })
        db1.config[:open] = true
        dbs = []
        20.times do
          dbs << DatabaseServer.server_for_new_shard
        end
        expect(dbs).to include(db1)
        expect(dbs).to include(db2)
      end
    end

    describe "#primary_shard" do
      it "works even without a shards table" do
        expect(Shard.default).to be_a(DefaultShard)
        expect(Shard.default.database_server).not_to receive(:shards)
        expect(Shard.default.database_server.primary_shard).to eq Shard.default
      end
    end

    describe "#primary_shard_id" do
      include RSpecHelper

      let(:cache) { ::ActiveSupport::Cache::MemoryStore.new }
      let(:db) { DatabaseServer.create(Shard.default.database_server.config) }
      let!(:primary) { db.shards.create! }

      around do |example|
        original_cache = Switchman.instance_variable_get(:@cache)
        Switchman.cache = cache
        example.run
      ensure
        Switchman.cache = original_cache
      end

      def cache_key(server)
        ["db_server_primary_shard_id", server.id]
      end

      it "caches the primary shard id, so other objects don't have to query for it" do
        expect(db.primary_shard_id).to be primary.id
        expect(cache.read(cache_key(db))).to be primary.id

        fresh = DatabaseServer.new(db.id, db.config)
        expect(fresh).not_to receive(:shards)
        expect(fresh.primary_shard_id).to be primary.id
      end

      it "caches the absence of a primary shard" do
        primary.destroy
        expect(DatabaseServer.new(db.id, db.config).primary_shard_id).to be_nil

        fresh = DatabaseServer.new(db.id, db.config)
        expect(fresh).not_to receive(:shards)
        expect(fresh.primary_shard_id).to be_nil
      end

      it "uses the default shard's cache" do
        other_cache = ::ActiveSupport::Cache::MemoryStore.new
        Switchman.cache = -> { (Shard.current == Shard.default) ? cache : other_cache }

        @shard2.activate do
          expect(db.primary_shard_id).to be primary.id
        end
        expect(cache.read(cache_key(db))).to be primary.id
        expect(other_cache.read(cache_key(db))).to be_nil
      end

      it "doesn't cache the default database server, since sharding may not be set up yet" do
        server = Shard.default.database_server
        server.remove_instance_variable(:@primary_shard_id) if server.instance_variable_defined?(:@primary_shard_id)

        expect(server).not_to receive(:shards)
        expect(server.primary_shard_id).to be Shard.default.id
        expect(cache.exist?(cache_key(server))).to be false
      end
    end
  end
end
