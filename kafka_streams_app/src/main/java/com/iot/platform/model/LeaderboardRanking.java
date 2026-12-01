package com.iot.platform.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;
import java.time.Instant;
import java.util.*;

@JsonIgnoreProperties(ignoreUnknown = true)
public class LeaderboardRanking implements Serializable {
    private Map<String, EnergyBill> userBills = new HashMap<>();

    public LeaderboardRanking() {}

    public LeaderboardRanking addBill(EnergyBill bill) {
        if (bill != null && bill.getUser() != null) {
            userBills.put(bill.getUser(), bill);
        }
        return this;
    }

    public List<LeaderboardEntry> computeEntries() {
        List<EnergyBill> sorted = new ArrayList<>(userBills.values());
        // Rank by energy cost ascending (most efficient home wins)
        sorted.sort(Comparator.comparingDouble(EnergyBill::getCost));

        List<LeaderboardEntry> entries = new ArrayList<>();
        int rank = 1;
        String now = Instant.now().toString();
        for (EnergyBill bill : sorted) {
            entries.add(new LeaderboardEntry(
                    bill.getUser(),
                    bill.getCost(),
                    rank++,
                    bill.getComfortPercent(),
                    now
            ));
        }
        return entries;
    }

    public Map<String, EnergyBill> getUserBills() { return userBills; }
    public void setUserBills(Map<String, EnergyBill> userBills) { this.userBills = userBills; }
}
