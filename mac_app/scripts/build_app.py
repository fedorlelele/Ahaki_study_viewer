"""Build ASV.app with its offline questions and embedded Sparkle framework."""

import argparse
import fcntl
import os
import plistlib
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

from package_data import package


MAC = Path(__file__).resolve().parents[1]
INFO = MAC / "Packaging" / "Info.plist"
SCRATCH = Path(os.environ.get("ASV_SWIFT_SCRATCH_PATH", MAC / ".build")).resolve()
# An Intel-only Python on Apple Silicon otherwise launches Xcode tools under Rosetta.
HAS_ARM64 = subprocess.run(["/usr/bin/arch", "-arm64", "/usr/bin/true"],
                           capture_output=True).returncode == 0
HOST_ARCH = "arm64" if HAS_ARM64 else "x86_64"


def run(*args, **kwargs):
    return subprocess.run(["/usr/bin/arch", f"-{HOST_ARCH}", *args], check=True, **kwargs)


def sparkle_root():
    roots = list((SCRATCH / "artifacts").glob("*/Sparkle/Sparkle.xcframework"))
    if len(roots) != 1:
        raise RuntimeError("SwiftPMが展開したSparkleパッケージを特定できません。")
    return roots[0].parent


def package_study_service(resources):
    public_web = MAC.parent / "docs" / "web_app"
    config = (public_web / "config.js").read_text(encoding="utf-8")
    fields = re.findall(r'^\s*window\.(SUPABASE_URL|SUPABASE_KEY|AI_API_BASE)\s*=\s*"([^"]+)"\s*;', config, re.MULTILINE)
    values = dict(fields)
    if (not re.fullmatch(r"https://[a-z0-9-]+\.supabase\.co", values.get("SUPABASE_URL", ""))
            or not re.fullmatch(r"https://[a-z0-9.-]+", values.get("AI_API_BASE", ""))
            or not re.fullmatch(r"sb_publishable_[\w-]+", values.get("SUPABASE_KEY", ""))):
        raise ValueError("Web版の公開用Supabase設定を確認してください。")
    public = "\n".join(f'window.{name} = "{values[name]}";' for name in ("SUPABASE_URL", "SUPABASE_KEY", "AI_API_BASE"))
    (resources / "StudyWebConfig.js").write_text(public, encoding="utf-8")
    shutil.copy(public_web / "shared" / "questions.js", resources / "StudyQuestionRules.js")
    shutil.copy(MAC.parent / "docs/output/web/questions_manifest.json", resources / "StudyBundledManifest.json")


def sign(app, identity):
    if identity:
        codesign = ["codesign", "--force", "--timestamp", "--options", "runtime", "--sign", identity]
        framework = app / "Contents" / "Frameworks" / "Sparkle.framework"
        helpers = framework / "Versions" / "B"
        run(*codesign, helpers / "XPCServices/Installer.xpc")
        run(*codesign, "--preserve-metadata=entitlements", helpers / "XPCServices/Downloader.xpc")
        run(*codesign, helpers / "Autoupdate")
        run(*codesign, helpers / "Updater.app")
        run(*codesign, framework)
        run(*codesign, app)
    else:
        run("codesign", "--force", "--sign", "-", app)
    run("codesign", "--verify", "--deep", "--strict", app)


def build(version=None, universal=False, identity=None, destination=None):
    info = plistlib.loads(INFO.read_bytes())
    if version is not None:
        if not re.fullmatch(r"(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)", version):
            raise ValueError("バージョンには 0.1.1 のような数字3組を指定してください。")
        info.update(CFBundleVersion=version, CFBundleShortVersionString=version)

    products = []
    for arch in (["arm64", "x86_64"] if universal else [HOST_ARCH]):
        command = ["/usr/bin/xcrun", "swift", "build", "--package-path", MAC, "--scratch-path", SCRATCH,
                   "-c", "release", "--arch", arch]
        if os.environ.get("ASV_SWIFT_CACHE_PATH"):
            command.extend(["--cache-path", os.environ["ASV_SWIFT_CACHE_PATH"]])
        run(*command, "--product", "ASVMac")
        directory = Path(run(*command, "--show-bin-path", capture_output=True, text=True).stdout.strip())
        products.append(directory / "ASVMac")

    output = destination or MAC / "build"
    output.mkdir(parents=True, exist_ok=True)
    result = output / "ASV.app"
    with tempfile.TemporaryDirectory(dir=output, prefix=".asv-build-") as temp:
        staging = Path(temp)
        app = staging / "ASV.app"
        contents = app / "Contents"
        resources = contents / "Resources"
        executable = contents / "MacOS" / "ASVMac"
        executable.parent.mkdir(parents=True)
        resources.mkdir()
        (contents / "Info.plist").write_bytes(plistlib.dumps(info))
        if universal:
            run("lipo", "-create", *products, "-output", executable)
        else:
            shutil.copy(products[0], executable)
        run("install_name_tool", "-add_rpath", "@executable_path/../Frameworks", executable)

        sparkle = sparkle_root()
        framework = sparkle / "Sparkle.xcframework/macos-arm64_x86_64/Sparkle.framework"
        shutil.copytree(framework, contents / "Frameworks/Sparkle.framework", symlinks=True,
                        copy_function=shutil.copy)
        shutil.copy(sparkle / "LICENSE", resources / "Sparkle-LICENSE.txt")
        shutil.copy(MAC / "Packaging/AppIcon.icns", resources / "AppIcon.icns")
        package(resources)
        package_study_service(resources)
        sign(app, identity)

        with (output / ".asv-build.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            previous = staging / "previous.app"
            if result.exists():
                os.rename(result, previous)
            try:
                os.rename(app, result)
            except OSError:
                if previous.exists():
                    os.rename(previous, result)
                raise
    print(result, flush=True)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", help="CFBundleVersion and display version, e.g. 0.1.1")
    parser.add_argument("--universal", action="store_true", help="include Apple Silicon and Intel")
    parser.add_argument("--sign-identity", help="Developer ID Application identity in your Keychain")
    args = parser.parse_args()
    build(args.version, args.universal, args.sign_identity)
