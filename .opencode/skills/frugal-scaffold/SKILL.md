---
name: frugal-scaffold
description: Create a new Python, C++, JavaScript, TypeScript or Java project from a frugal scaffold template instead of hand-writing boilerplate. Use when asked to start, scaffold or bootstrap one.
---

1. `frugal scaffold list` to see available templates and their required variables.
   Templates: `python-cli`, `python-library`, `cpp-cmake`, `cpp-library`, `ts-library`,
   `js-node` (plain ESM, no deps), `ts-node` (tsc + node --test), `java-maven` (Java 17,
   JUnit 5; `package_name` like `com.example.app` becomes the source directory path).
2. Map what the user described onto a template name and its variables (`project_name`,
   `package_name`/`target_name`, etc.) -- this mapping is the one part of this skill
   that needs judgment; everything else below is mechanical.
3. `frugal scaffold new <template> <dest> --var k=v ...`. It refuses a non-empty `dest`
   and validates required variables up front, so a validation error means the mapping
   in step 2 was incomplete, not that something needs to be worked around.
4. Report what was created; don't regenerate the same boilerplate by hand afterward.
