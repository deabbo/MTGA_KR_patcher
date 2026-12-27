plugins {
    alias(libs.plugins.android.application)
}

android {
    namespace = "com.deabbo.mtgakrpatcher"
    compileSdk {
        version = release(37)
    }

    defaultConfig {
        applicationId = "com.deabbo.mtgakrpatcher.v2"
        minSdk = 26
        targetSdk = 37
        versionCode = 8
        versionName = "2.1.2"

        testInstrumentationRunner = "androidx.test.runner.AndroidJUnitRunner"
    }

    sourceSets.getByName("main").assets.directories.add("../../app/fonts")

    buildFeatures {
        aidl = true
        buildConfig = true
    }

    lint {
        disable.add("Instantiatable")
        abortOnError = true
    }


    buildTypes {
        debug {
            applicationIdSuffix = ".debug"
            versionNameSuffix = "-debug"
        }
        release {
            optimization {
                enable = false
            }
        }
    }
    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_11
        targetCompatibility = JavaVersion.VERSION_11
    }
}

dependencies {
    implementation(libs.androidx.activity.ktx)
    implementation(libs.androidx.appcompat)
    implementation(libs.androidx.constraintlayout)
    implementation(libs.androidx.core.ktx)
    implementation(libs.material)
    testImplementation(libs.junit)
    androidTestImplementation(libs.androidx.espresso.core)
    androidTestImplementation(libs.androidx.junit)
    val shizukuVersion = "13.1.5"
    implementation("dev.rikka.shizuku:api:$shizukuVersion")
    implementation("dev.rikka.shizuku:provider:$shizukuVersion")
    implementation("com.github.MuntashirAkon:libadb-android:3.1.1")
    implementation("org.conscrypt:conscrypt-android:2.10.0")
    implementation("com.github.MuntashirAkon:sun-security-android:1.1")
}