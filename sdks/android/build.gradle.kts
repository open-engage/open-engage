// Open-Engage Android SDK library module (CARD-013).
// Versions below are [UNVERIFIED] in this environment (no Gradle/Android SDK
// was available to verify them — see README "Toolchain status"). They follow
// the 05 §3.2 mechanism choices: Room queue + WorkManager unique flush work.
plugins {
    id("com.android.library") version "8.5.2" // [UNVERIFIED]
    id("org.jetbrains.kotlin.android") version "1.9.24" // [UNVERIFIED]
    id("com.google.devtools.ksp") version "1.9.24-1.0.20" // [UNVERIFIED]
}

android {
    namespace = "com.openengage.sdk"
    compileSdk = 34 // [UNVERIFIED]

    defaultConfig {
        minSdk = 24 // [UNVERIFIED]
        testInstrumentationRunner = "androidx.test.runner.AndroidJUnitRunner"
        consumerProguardFiles("consumer-rules.pro")
    }

    buildTypes {
        release {
            isMinifyEnabled = false
            proguardFiles(
                getDefaultProguardFile("proguard-android-optimize.txt"),
                "proguard-rules.pro"
            )
        }
    }
    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
    kotlinOptions {
        jvmTarget = "17"
    }
}

dependencies {
    implementation("androidx.room:room-runtime:2.6.1") // [UNVERIFIED]
    implementation("androidx.room:room-ktx:2.6.1") // [UNVERIFIED]
    ksp("androidx.room:room-compiler:2.6.1") // [UNVERIFIED]
    implementation("androidx.work:work-runtime-ktx:2.9.0") // [UNVERIFIED]
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-android:1.8.1") // [UNVERIFIED]

    testImplementation("junit:junit:4.13.2") // [UNVERIFIED]
    testImplementation("org.robolectric:robolectric:4.12.2") // [UNVERIFIED]
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:1.8.1") // [UNVERIFIED]
    androidTestImplementation("androidx.test.ext:junit:1.2.1") // [UNVERIFIED]
    androidTestImplementation("androidx.test:runner:1.6.2") // [UNVERIFIED]
}
