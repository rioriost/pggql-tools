# SPDX-License-Identifier: MIT
# Homebrew Formula for pggql-tools
#
# Usage (from local checkout or tap):
#   brew install --build-from-source ./packaging/homebrew/pggql-tools.rb

class PggqlTools < Formula
  desc "Offline, batch-first, resumable graph migration and verification CLI for PostgreSQL pggql"
  homepage "https://github.com/rioriost/pggql-tools"
  url "https://github.com/rioriost/pggql-tools.git",
      tag:      "v1.0.1",
      revision: "b926c05a1e7e9a8ff9b20421cc7cbd6a56e45d13"
  version "1.0.1"
  license "MIT"
  head "https://github.com/rioriost/pggql-tools.git", branch: "main"

  depends_on "go" => :build

  def install
    ldflags = "-s -w -X main.Version=#{version}"
    system "go", "build", *std_go_args(ldflags: ldflags), "./cmd/pggql-tools"
  end

  test do
    assert_match version.to_s, shell_output("#{bin}/pggql-tools version")
  end
end
