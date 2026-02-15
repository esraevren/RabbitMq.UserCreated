using System;
using System.Collections.Generic;
using System.Text;

namespace Bus.Shared.Events
{
    public abstract record BaseEvent
    {
        public Guid MessageId => Guid.NewGuid();
        public DateTime Created => DateTime.UtcNow;
    }
}