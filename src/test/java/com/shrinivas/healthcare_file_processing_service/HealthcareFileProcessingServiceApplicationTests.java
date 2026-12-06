package com.shrinivas.healthcare_file_processing_service;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class HealthcareFileProcessingServiceApplicationTests {

	@Test
	void contextLoads() {
	}

}
