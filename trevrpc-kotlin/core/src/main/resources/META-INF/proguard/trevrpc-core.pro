# zstd-jni is optional: apps add it only when they configure compression, and Compression.kt reports
# its absence at run time. zstd-jni's AAR ships the rules its native code needs.
-dontwarn com.github.luben.zstd.**
