# frozen_string_literal: true

class CreateAppendagesFaces < ActiveRecord::Migration[7.1]
  def change
    create_join_table :appendages, :faces
  end
end
