using Consumer.DataBase.Entities;
using Microsoft.EntityFrameworkCore;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Consumer.DataBase
{
    public class EmployeeReportDbContext : DbContext
    {

        public EmployeeReportDbContext(DbContextOptions<EmployeeReportDbContext> options)
            : base(options)
        {
        }
        public DbSet<EmployeeReport> Reports { get; set; }
      

    }
}
