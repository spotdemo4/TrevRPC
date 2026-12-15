// The build's own task types, in Java so that building them needs nothing beyond Gradle's API, which
// Gradle provides offline: no plugin or library to resolve, lock or verify.
plugins {
    java
}

dependencies {
    implementation(gradleApi())
}
