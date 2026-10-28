"""profile_json() resolution order (ISS-114): env > packaged hl7lite/data > repo checkout."""
import hl7lite
from hl7lite import hl7_core_path as hp


# frugal: verifies REQ-068
def test_profile_order(tmp_path, monkeypatch):
    env = tmp_path / "e.json"
    env.write_text("ENV")
    pkg = tmp_path / "pkg"
    (pkg / "data").mkdir(parents=True)
    (pkg / "data" / "emory.profile.json").write_text("PKG")
    repo = tmp_path / "repo.json"
    repo.write_text("REPO")
    monkeypatch.setattr(hp, "_DEFAULT_PROFILE", repo)
    monkeypatch.setattr(hp.resources, "files", lambda _n: pkg)
    monkeypatch.setenv(hp.PROFILE_ENV, str(env))
    assert hp.profile_json() == "ENV"
    monkeypatch.delenv(hp.PROFILE_ENV)
    assert hp.profile_json() == "PKG"
    (pkg / "data" / "emory.profile.json").unlink()
    assert hp.profile_json() == "REPO"
