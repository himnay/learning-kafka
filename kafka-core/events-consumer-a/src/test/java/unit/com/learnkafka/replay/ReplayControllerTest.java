package com.learnkafka.replay;

import com.learnkafka.consumer.LibraryEventsConsumer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.Set;

import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
@DisplayName("ReplayController: 202 for the partition's owner, 409 for the other app, 400 for a bad offset")
class ReplayControllerTest {

    @Mock
    LibraryEventsConsumer consumer;

    MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        var controller = new ReplayController(consumer);
        ReflectionTestUtils.setField(controller, "appName", "events-consumer-test");
        mockMvc = MockMvcBuilders.standaloneSetup(controller).build();
    }

    @Test
    @DisplayName("An owned partition: 202 and the seek is queued")
    void ownedPartition_isAccepted() throws Exception {
        when(consumer.replay(1, 8)).thenReturn(true);

        mockMvc.perform(post("/v1/library-events/replay?partition=1&offset=8"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.fromOffset").value(8));
    }

    @Test
    @DisplayName("A partition the other app owns: 409 with the partitions this app has")
    void otherAppsPartition_isAConflict() throws Exception {
        when(consumer.replay(1, 8)).thenReturn(false);
        when(consumer.assignedPartitions()).thenReturn(Set.of(2));

        mockMvc.perform(post("/v1/library-events/replay?partition=1&offset=8"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.ownedPartitions[0]").value(2));
    }

    @Test
    @DisplayName("A negative offset: 400, instead of a 202 for a seek that fails later on the consumer thread")
    void negativeOffset_isRejected() throws Exception {
        mockMvc.perform(post("/v1/library-events/replay?partition=1&offset=-1"))
                .andExpect(status().isBadRequest());

        verify(consumer, never()).replay(anyInt(), anyLong());
    }
}
