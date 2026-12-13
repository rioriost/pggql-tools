# SPDX-License-Identifier: MIT
# Homebrew Formula for pggql-tools
#
# Usage (from local checkout or tap):
#   brew install --build-from-source ./packaging/homebrew/pggql-tools.rb

class PggqlTools < Formula
  desc "Offline, batch-first, resumable graph migration and verification CLI for PostgreSQL pggql"
  homepage "https://github.com/rioriost/pggql-tools"
  url "https://github.com/rioriost/pggql-tools/archive/refs/tags/v1.0.0-rc3.tar.gz"
  version "1.0.0-rc3"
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
