# Homebrew formula for tuitab.
#
# To publish this formula, create a tap repository:
#   https://github.com/denisotree/homebrew-tuitab
# and place this file at Formula/tuitab.rb inside that repo.
#
# Users install via:
#   brew tap denisotree/tuitab
#   brew install tuitab
#
# Before a release: replace sha256 values with the real checksums from
# `shasum -a 256 <tarball>` for each GitHub Release asset.

class Tuitab < Formula
  desc "Terminal tabular data explorer — CSV/JSON/YAML/TOML/Parquet/Excel/SQLite viewer"
  homepage "https://github.com/denisotree/tuitab"
  license "Apache-2.0"
  head "https://github.com/denisotree/tuitab.git", branch: "master"

  on_macos do
    on_arm do
      url "https://github.com/denisotree/tuitab/releases/download/v0.11.4/tuitab-v0.11.4-aarch64-apple-darwin.tar.gz"
      sha256 "fabd45ebc69d93a0aa5fe761c3d8681369816133990da42f30fa09af57b57917"
      version "0.11.4"
    end
    on_intel do
      url "https://github.com/denisotree/tuitab/releases/download/v0.11.4/tuitab-v0.11.4-x86_64-apple-darwin.tar.gz"
      sha256 "d95e3d01e17809e874a19e23983c3dacc5d927ccc386a6da058057b4964ba26c"
      version "0.11.4"
    end
  end
  on_linux do
    on_arm do
      url "https://github.com/denisotree/tuitab/releases/download/v0.11.4/tuitab-v0.11.4-aarch64-unknown-linux-gnu.tar.gz"
      sha256 "f253bf7097a6a57d4672683e83be9392d46fe8f10de02de4537894a1026d7d7d"
      version "0.11.4"
    end
    on_intel do
      url "https://github.com/denisotree/tuitab/releases/download/v0.11.4/tuitab-v0.11.4-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "272d76ee8306eb568dad6fbe04ed65972ce747f6a1a29603ff17a00f4be6d0d5"
      version "0.11.4"
    end
  end

  def install
    bin.install "tuitab"
    bin.install_symlink bin/"tuitab" => "ttab"
    bin.install_symlink bin/"tuitab" => "ttb"
  end

  test do
    assert_match version.to_s, shell_output("#{bin}/tuitab --version")
    assert_match version.to_s, shell_output("#{bin}/ttab --version")
    assert_match version.to_s, shell_output("#{bin}/ttb --version")
  end
end
