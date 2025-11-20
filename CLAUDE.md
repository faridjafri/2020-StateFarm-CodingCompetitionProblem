# CLAUDE.md - AI Assistant Guide

## Project Overview

This is the **2020 State Farm Coding Competition** repository - a Java-based coding challenge focused on insurance data processing and analysis. The project involves implementing 10 different methods to query and analyze CSV data files containing information about insurance agents, customers, claims, and vendors.

**Project Type**: Coding Competition / Programming Challenge
**Language**: Java
**Build Tool**: Maven
**Testing Framework**: JUnit 4.12

## Repository Structure

```
2020-StateFarm-CodingCompetitionProblem/
├── src/
│   ├── main/
│   │   ├── java/sf/codingcompetition2020/
│   │   │   ├── CodingCompCsvUtil.java          # Main implementation file (10 methods to implement)
│   │   │   └── structures/                      # Data model classes
│   │   │       ├── Agent.java
│   │   │       ├── Claim.java
│   │   │       ├── Customer.java
│   │   │       ├── Dependent.java
│   │   │       └── Vendor.java
│   │   └── resources/
│   │       └── DataFiles/                       # CSV data files
│   │           ├── agents.csv
│   │           ├── claims.csv
│   │           ├── customers.csv
│   │           └── vendors.csv
│   └── test/
│       └── java/sf/codingcompetition2020/
│           └── CodingCompCsvUtilTest.java       # JUnit test suite (10 tests)
├── pom.xml                                      # Maven configuration
├── feedback.txt                                 # Competition feedback template
└── README.md                                    # Competition instructions
```

## Core Components

### 1. Main Implementation File: `CodingCompCsvUtil.java`

This is the primary file requiring implementation. It contains 10 stub methods that need to be implemented:

1. **`readCsvFile()`** - Generic CSV reader returning list of typed objects
2. **`getAgentCountInArea()`** - Count agents in a specific area
3. **`getAgentsInAreaThatSpeakLanguage()`** - Filter agents by area and language
4. **`countCustomersFromAreaThatUseAgent()`** - Count customers using a specific agent
5. **`getCustomersRetainedForYearsByPlcyCostAsc()`** - Get customers by years of service, sorted by premium cost
6. **`getLeadsForInsurance()`** - Find customers with no active policies (leads)
7. **`getVendorsWithGivenRatingThatAreInScope()`** - Filter vendors by area, rating, and scope
8. **`getUndisclosedDrivers()`** - Find customers age 40-50 with specific vehicle/dependent criteria
9. **`getAgentIdGivenRank()`** - Rank agents by average customer satisfaction rating
10. **`getCustomersWithClaims()`** - Find customers with claims filed within X months

### 2. Data Model Classes (`structures/`)

All structure classes contain private fields **without getters/setters** (they need to be added for implementation):

**Agent.java**
- `int agentId`
- `String area`
- `String language`
- `String firstName`
- `String lastName`

**Customer.java**
- `int customerId`
- `String firstName`, `String lastName`
- `int age`
- `String area`
- `int agentId`, `short agentRating`
- `String primaryLanguage`
- `List<Dependent> dependents`
- `boolean homePolicy`, `boolean autoPolicy`, `boolean rentersPolicy`
- `String totalMonthlyPremium` (stored as string with "$" prefix, e.g., "$388")
- `short yearsOfService`
- `Integer vehiclesInsured`

**Claim.java**
- `int claimId`
- `int customerId`
- `boolean closed`
- `int monthsOpen`

**Vendor.java**
- `int vendorId`
- `String area`
- `int vendorRating`
- `boolean inScope`

**Dependent.java**
- `String firstName`
- `String lastName`

### 3. Test File: `CodingCompCsvUtilTest.java`

Contains 10 JUnit tests corresponding to each method. Test file includes:
- File path constants for CSV files
- Expected results for validation
- Multiple test cases per method to verify edge cases

## Dependencies

Defined in `pom.xml`:

```xml
<dependencies>
    <!-- JUnit 4.12 for testing -->
    <dependency>
        <groupId>junit</groupId>
        <artifactId>junit</artifactId>
        <version>4.12</version>
        <scope>test</scope>
    </dependency>

    <!-- Jackson CSV for CSV parsing -->
    <dependency>
        <groupId>com.fasterxml.jackson.dataformat</groupId>
        <artifactId>jackson-dataformat-csv</artifactId>
        <version>2.11.2</version>
    </dependency>
</dependencies>
```

**Key Library**: Jackson CSV for reading and parsing CSV files into Java objects.

## Development Workflows

### Building the Project

```bash
# Clean and compile
mvn clean compile

# Run tests
mvn test

# Package as JAR
mvn package
```

### Running Tests

```bash
# Run all tests
mvn test

# Run specific test
mvn test -Dtest=CodingCompCsvUtilTest#test1

# Run with verbose output
mvn test -X
```

### Typical Development Cycle

1. **Implement a method** in `CodingCompCsvUtil.java`
2. **Add getters/setters** to structure classes as needed
3. **Run the corresponding test** to verify correctness
4. **Iterate** until test passes
5. **Move to next method**

## Key Conventions & Best Practices

### 1. CSV Parsing with Jackson

The project uses Jackson CSV library. Typical pattern:

```java
CsvMapper mapper = new CsvMapper();
CsvSchema schema = CsvSchema.emptySchema().withHeader();
ObjectReader reader = mapper.readerFor(ClassName.class).with(schema);
MappingIterator<ClassName> iterator = reader.readValues(new File(filePath));
List<ClassName> list = iterator.readAll();
```

### 2. Data Model Requirements

- **Add getters and setters** to all structure classes (they're currently missing)
- Use Jackson annotations if needed (`@JsonProperty`) for CSV field mapping
- The `totalMonthlyPremium` field is a String with "$" prefix - parse carefully when sorting
- `dependents` in Customer is a List that may need special handling

### 3. Common Patterns

**Filtering by area:**
```java
.filter(item -> item.getArea().equals(area))
```

**Sorting by numeric premium:**
```java
// Remove "$" and parse to integer for sorting
.sorted(Comparator.comparingInt(c ->
    Integer.parseInt(c.getTotalMonthlyPremium().replace("$", ""))))
```

**Checking for leads (no policies):**
```java
.filter(c -> !c.isHomePolicy() && !c.isAutoPolicy() && !c.isRentersPolicy())
```

### 4. Edge Cases to Consider

- **Null values** in CSV files
- **Empty lists** when filtering returns no results
- **String comparisons** are case-sensitive
- **Age ranges** are inclusive (e.g., 40-50 means 40 ≤ age ≤ 50)
- **inScope parameter** in method #7: if `false`, return ALL vendors; if `true`, return ONLY in-scope vendors

### 5. Test Expectations

- Tests use **exact equality** checks (`assertEquals`)
- Pay attention to list sizes, specific indices, and exact values
- Some tests check multiple assertions (size, specific elements, field values)

## Common Implementation Tasks

### Task 1: Implement Generic CSV Reader (#1)

This is the foundation method used by others:

```java
public <T> List<T> readCsvFile(String filePath, Class<T> classType) {
    // Use Jackson CSV to read and parse
    // Return list of typed objects
}
```

### Task 2: Add Getters/Setters to Structure Classes

All structure classes need public getters and setters:

```java
public class Agent {
    private int agentId;

    public int getAgentId() { return agentId; }
    public void setAgentId(int agentId) { this.agentId = agentId; }
    // ... repeat for all fields
}
```

### Task 3: Implement Filtering Methods

Many methods follow this pattern:
1. Read CSV using `readCsvFile()`
2. Filter using Stream API
3. Return filtered list or count

### Task 4: Handle Multiple CSV Files

Methods #4 and #10 accept `Map<String,String>` with multiple CSV file paths:
- Key: `"agentList"`, `"customerList"`, `"claimList"`
- Value: file path

### Task 5: Implement Ranking/Sorting

Method #9 requires:
1. Group customers by agentId
2. Calculate average rating per agent
3. Rank agents by average rating
4. Return agent ID at specific rank

## Testing Strategy

### Running Individual Tests

Each test method corresponds to a challenge problem:

```bash
mvn test -Dtest=CodingCompCsvUtilTest#test1
mvn test -Dtest=CodingCompCsvUtilTest#getAgentCountInArea
mvn test -Dtest=CodingCompCsvUtilTest#getLeadsForInsurance
```

### Understanding Test Failures

- **NullPointerException**: Missing getters/setters or null CSV data
- **ClassCastException**: Type mismatch in generic method
- **AssertionError**: Logic error in implementation
- **FileNotFoundException**: Incorrect CSV file path

### Expected Test Results

Document in `feedback.txt`:
- Number of passing JUnit tests
- Steps taken to implement solutions
- Any enhancements or optimizations added

## Git Workflow

### Branch Strategy

Currently on: `claude/claude-md-mi74kzdgk5wkpyjn-01BWFkJ2v7As5PKuX9ds1EC1`

### Committing Work

```bash
# Stage changes
git add .

# Commit with descriptive message
git commit -m "Implement method #1: CSV reader with Jackson"

# Push to remote branch
git push -u origin claude/claude-md-mi74kzdgk5wkpyjn-01BWFkJ2v7As5PKuX9ds1EC1
```

### Pull Request

When all methods are implemented and tests pass:
1. Open PR against the main StateFarm repository
2. Include test results in description
3. Document any special approaches or optimizations

## Troubleshooting

### Common Issues

**Issue**: Tests fail with `NullPointerException` on getter calls
**Solution**: Add getters/setters to all structure classes

**Issue**: CSV parsing fails
**Solution**: Ensure Jackson annotations match CSV headers, configure CsvMapper correctly

**Issue**: Sorting by premium doesn't work correctly
**Solution**: Remove "$" prefix and parse to integer before sorting

**Issue**: Method returns wrong count/size
**Solution**: Check filter conditions, especially inclusive vs exclusive ranges

**Issue**: Can't read dependents from Customer CSV
**Solution**: May need custom deserializer for List<Dependent> field

### Debug Tips

1. **Print intermediate results** to understand data
2. **Check CSV file structure** in `src/main/resources/DataFiles/`
3. **Run single test** to isolate issues
4. **Verify file paths** are correct (relative to project root)
5. **Use IDE debugger** to step through Stream operations

## File Paths Reference

All tests use these relative paths:

```java
agentFilePath = "src/main/resources/DataFiles/agents.csv"
claimFilePath = "src/main/resources/DataFiles/claims.csv"
customerFilePath = "src/main/resources/DataFiles/customers.csv"
vendorFilePath = "src/main/resources/DataFiles/vendors.csv"
```

## Competition Context

This is a **coding competition** project where:
- Goal is to implement all 10 methods correctly
- Success measured by number of passing JUnit tests
- Code should be clean, efficient, and well-documented
- Final submission via pull request
- Competition email: codingcompetition@statefarm.com

## Success Criteria

A complete implementation should:
- ✅ Have all structure classes with proper getters/setters
- ✅ Implement all 10 methods in `CodingCompCsvUtil.java`
- ✅ Pass all 10 JUnit tests
- ✅ Handle edge cases and null values gracefully
- ✅ Use Java 8+ Stream API for clean, functional code
- ✅ Be properly documented with comments
- ✅ Have completed `feedback.txt` file

## Additional Resources

- **Problem Statement**: `2020 Java Coding Competition Problem Statement.pdf` (referenced but not in repo)
- **Line Endings**: https://help.github.com/articles/dealing-with-line-endings/
- **Jackson CSV Documentation**: https://github.com/FasterXML/jackson-dataformats-text

---

**Last Updated**: 2025-11-20
**Repository**: faridjafri/2020-StateFarm-CodingCompetitionProblem
**Branch**: claude/claude-md-mi74kzdgk5wkpyjn-01BWFkJ2v7As5PKuX9ds1EC1
