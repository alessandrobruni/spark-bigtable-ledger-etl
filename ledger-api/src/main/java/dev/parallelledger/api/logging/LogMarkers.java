package dev.parallelledger.api.logging;

import org.slf4j.Marker;
import org.slf4j.MarkerFactory;

/** SLF4J markers: a label attached to a log event, rendered by the log pattern in application.yml. */
public final class LogMarkers {

    /** Important results (a table loaded, a job finished): shown with a blue diamond in the console. */
    public static final Marker MILESTONE = MarkerFactory.getMarker("MILESTONE");

    private LogMarkers() {
    }
}
