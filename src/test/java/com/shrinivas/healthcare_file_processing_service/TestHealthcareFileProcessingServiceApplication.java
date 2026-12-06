package com.shrinivas.healthcare_file_processing_service;

import org.springframework.boot.SpringApplication;

public class TestHealthcareFileProcessingServiceApplication {

	public static void main(String[] args) {
		SpringApplication.from(HealthcareFileProcessingServiceApplication::main).with(TestcontainersConfiguration.class).run(args);
	}

}
